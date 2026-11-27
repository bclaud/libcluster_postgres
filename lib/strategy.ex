defmodule LibclusterPostgres.Strategy do
  @moduledoc """
  A libcluster strategy that uses Postgres LISTEN/NOTIFY to determine the cluster topology.

  Every node `NOTIFY`s its name on a shared channel each `:heartbeat_interval` ms,
  and connects to the names it hears.

  ## Security

  `NOTIFY` needs no privilege beyond logging in, so any role that can connect to
  the database can send a heartbeat. Each heartbeat is therefore signed with an
  HMAC keyed on the Erlang cookie, and only a payload with a valid signature is
  turned into an atom. Unsigned or forged payloads are dropped (and summarised in
  the logs at most once per `:invalid_log_interval`), so they can neither exhaust
  the atom table nor make the node dial arbitrary addresses.

  The channel name is visible in `pg_stat_activity`, Postgres logs and query
  monitoring tools, so it must never be derived from the cookie and is required.

  ## Resilience

  Both connections connect asynchronously and reconnect on their own, so an
  unreachable or blackholed database never crashes the strategy (or, through the
  supervisor's restart limit, the application). Connection attempts run in a
  separate process, since connecting to an unreachable node blocks for
  `net_setuptime`. A failing peer is logged once and retried with exponential
  backoff, capped at `:max_backoff`.

  ## Options

    * `:channel_name` (required) - the channel all nodes LISTEN and NOTIFY on.
    * `:heartbeat_interval` - defaults to `5_000`.
    * `:max_backoff` - longest wait between attempts to a failing peer, defaults
      to `300_000`.
    * `:invalid_log_interval` - defaults to `60_000`.
    * `:connect_timeout` - defaults to `5_000`.
    * Postgrex connection options: `:hostname`, `:port`, `:username`, `:password`,
      `:database`, `:ssl`, `:ssl_opts`, `:socket`, `:socket_dir`,
      `:socket_options`, `:parameters`.
  """
  use GenServer

  alias Cluster.Strategy.State

  @postgrex_keys [:hostname, :username, :password, :database, :port] ++
                   [:ssl, :ssl_opts, :socket, :socket_dir, :socket_options, :parameters] ++
                   [:connect_timeout]

  # An unreachable node blocks for net_setuptime (~7s); a peer whose attempt never
  # reports back is retried after this.
  @in_flight_timeout 30_000

  def start_link([%State{} = state]), do: GenServer.start_link(__MODULE__, state)

  @impl GenServer
  def init(%State{config: config} = state) do
    channel =
      case Keyword.fetch(config, :channel_name) do
        {:ok, channel} when is_binary(channel) and channel != "" ->
          channel

        _missing ->
          raise ArgumentError,
                "#{inspect(__MODULE__)} requires a :channel_name. It is visible to " <>
                  "anyone who can inspect the database, so never derive it from the cookie."
      end

    conn_opts =
      config
      |> Keyword.take(@postgrex_keys)
      |> Keyword.put_new(:connect_timeout, 5_000)

    {:ok, conn} = Postgrex.start_link([pool_size: 1] ++ conn_opts)

    {:ok, listener} =
      Postgrex.Notifications.start_link([sync_connect: false, auto_reconnect: true] ++ conn_opts)

    interval = Keyword.get(config, :heartbeat_interval, 5_000)

    meta = %{
      conn: conn,
      listener: listener,
      channel: channel,
      interval: interval,
      max_backoff: Keyword.get(config, :max_backoff, 300_000),
      invalid_log_interval: Keyword.get(config, :invalid_log_interval, 60_000),
      # node => %{retry_at: ms, backoff: ms}; backoff 0 = first attempt in flight
      peers: %{},
      invalid: %{count: 0, sample: nil, next_log_at: now()}
    }

    send(self(), :heartbeat)
    {:ok, %{state | meta: meta}, {:continue, :listen}}
  end

  # The listener connects before it answers, which with an unreachable (blackholed,
  # not refusing) database takes up to connect_timeout per attempt. A timeout here
  # would crash the strategy, and a retried call would register one more LISTEN per
  # attempt, so wait once without a timeout, outside init. It answers :eventually
  # while disconnected and re-LISTENs after every reconnect.
  @impl GenServer
  def handle_continue(:listen, %State{meta: meta} = state) do
    {_ok_or_eventually, _ref} =
      Postgrex.Notifications.listen(meta.listener, meta.channel, timeout: :infinity)

    {:noreply, state}
  end

  @impl GenServer
  def handle_info(:heartbeat, %State{meta: meta} = state) do
    params = [meta.channel, heartbeat_payload(node())]

    # Bounded so a stalled query can't hold up the notifications queued behind it.
    # queue: false fails at once while disconnected; safe because this
    # one-connection pool is only ever used from here.
    case Postgrex.query(meta.conn, "SELECT pg_notify($1, $2)", params,
           timeout: 1_000,
           queue: false
         ) do
      {:ok, _} ->
        :ok

      {:error, error} ->
        Cluster.Logger.warn(state.topology, "heartbeat failed: #{Exception.message(error)}")
    end

    Process.send_after(self(), :heartbeat, meta.interval)
    {:noreply, state |> report_invalid() |> forget_silent_peers()}
  end

  def handle_info(
        {:notification, _pid, _ref, channel, payload},
        %State{meta: %{channel: channel}} = state
      ) do
    case verify(payload) do
      {:ok, node} -> {:noreply, maybe_connect(state, node)}
      :error -> {:noreply, count_invalid(state, payload)}
    end
  end

  def handle_info({:connect_result, node, result}, %State{meta: meta} = state) do
    peers = connect_result(state, node, result, Map.get(meta.peers, node))
    {:noreply, %{state | meta: %{meta | peers: peers}}}
  end

  def handle_info(_unexpected, state), do: {:noreply, state}

  @doc false
  def heartbeat_payload(node), do: "#{node}|#{sign(to_string(node))}"

  defp maybe_connect(%State{meta: meta} = state, node) do
    peer = Map.get(meta.peers, node)

    cond do
      node == node() or node in apply_mfa(state.list_nodes) ->
        %{state | meta: %{meta | peers: Map.delete(meta.peers, node)}}

      peer != nil and now() < peer.retry_at ->
        state

      true ->
        start_attempt(state, node)
        in_flight = %{retry_at: now() + @in_flight_timeout, backoff: backoff(peer)}
        %{state | meta: %{meta | peers: Map.put(meta.peers, node, in_flight)}}
    end
  end

  defp start_attempt(%State{connect: {mod, fun, args}}, node) do
    parent = self()

    Task.start(fn ->
      result =
        try do
          apply(mod, fun, args ++ [node])
        catch
          kind, reason -> {kind, reason}
        end

      send(parent, {:connect_result, node, result})
    end)
  end

  defp connect_result(%State{meta: meta} = state, node, true, peer) do
    if backoff(peer) > 0,
      do: Cluster.Logger.info(state.topology, "connected to #{inspect(node)} after failures")

    Map.delete(meta.peers, node)
  end

  defp connect_result(%State{meta: meta} = state, node, result, peer) do
    previous = backoff(peer)
    backoff = if previous > 0, do: min(previous * 2, meta.max_backoff), else: meta.interval

    if previous == 0 do
      Cluster.Logger.warn(
        state.topology,
        "unable to connect to #{inspect(node)} (#{inspect(result)}); " <>
          "retrying with backoff, logged again only once it connects"
      )
    end

    Map.put(meta.peers, node, %{retry_at: now() + backoff, backoff: backoff})
  end

  # A peer whose heartbeats stopped would otherwise stay in the map.
  defp forget_silent_peers(%State{meta: meta} = state) do
    cutoff = now() - meta.max_backoff - @in_flight_timeout
    peers = :maps.filter(fn _node, peer -> peer.retry_at >= cutoff end, meta.peers)
    %{state | meta: %{meta | peers: peers}}
  end

  defp count_invalid(%State{meta: %{invalid: invalid} = meta} = state, payload) do
    invalid = %{invalid | count: invalid.count + 1, sample: invalid.sample || payload}
    %{state | meta: %{meta | invalid: invalid}}
  end

  # The payload is attacker-controlled: rate-limited and truncated to keep it from
  # driving log volume.
  defp report_invalid(%State{meta: %{invalid: %{count: count} = invalid} = meta} = state)
       when count > 0 do
    if now() >= invalid.next_log_at do
      Cluster.Logger.warn(
        state.topology,
        "ignored #{count} heartbeat(s) without a valid signature, e.g. " <>
          inspect(String.slice(invalid.sample, 0, 80))
      )

      invalid = %{count: 0, sample: nil, next_log_at: now() + meta.invalid_log_interval}
      %{state | meta: %{meta | invalid: invalid}}
    else
      state
    end
  end

  defp report_invalid(state), do: state

  defp verify(payload) do
    with [name, mac] <- String.split(payload, "|", parts: 2),
         expected = sign(name),
         true <- byte_size(mac) == byte_size(expected) and :crypto.hash_equals(mac, expected) do
      {:ok, String.to_atom(name)}
    else
      _unsigned_or_forged -> :error
    end
  end

  defp sign(name) do
    :hmac
    |> :crypto.mac(:sha256, Atom.to_string(Node.get_cookie()), name)
    |> Base.url_encode64(padding: false)
  end

  defp backoff(%{backoff: backoff}), do: backoff
  defp backoff(nil), do: 0

  defp apply_mfa({mod, fun, args}), do: apply(mod, fun, args)

  defp now, do: System.monotonic_time(:millisecond)
end
