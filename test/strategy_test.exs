defmodule LibclusterPostgres.StrategyTest do
  use ExUnit.Case, async: true

  @moduletag :capture_log

  import ExUnit.CaptureLog

  alias Cluster.Strategy.State
  alias LibclusterPostgres.Strategy

  @conn_opts [
    hostname: System.get_env("PGHOST", "localhost"),
    port: String.to_integer(System.get_env("PGPORT", "5432")),
    username: System.get_env("PGUSER", "postgres"),
    password: System.get_env("PGPASSWORD", "postgres"),
    database: System.get_env("PGDATABASE", "postgres")
  ]

  def connect(test_pid, node) do
    send(test_pid, {:connect, node})
    not String.starts_with?(Atom.to_string(node), "down@")
  end

  def list_nodes, do: []

  setup do
    channel = "cluster_test_#{System.unique_integer([:positive])}"
    conn = start_supervised!({Postgrex, @conn_opts})
    %{channel: channel, conn: conn}
  end

  defp start_strategy(config) do
    state = %State{
      topology: :test,
      connect: {__MODULE__, :connect, [self()]},
      list_nodes: {__MODULE__, :list_nodes, []},
      config: Keyword.merge(@conn_opts, config)
    }

    start_supervised!({Strategy, [state]})
  end

  defp notify(conn, channel, payload),
    do: Postgrex.query!(conn, "SELECT pg_notify($1, $2)", [channel, payload])

  defp wait_until(fun, attempts \\ 100) do
    cond do
      fun.() -> :ok
      attempts > 1 -> Process.sleep(10) && wait_until(fun, attempts - 1)
      true -> flunk("condition never held")
    end
  end

  # The strategy LISTENs asynchronously, so a NOTIFY sent too early is simply lost:
  # resend until it lands rather than guessing how long the LISTEN takes.
  defp notify_until_connected(conn, channel, node, attempts \\ 40) do
    notify(conn, channel, Strategy.heartbeat_payload(node))

    receive do
      {:connect, ^node} -> :ok
    after
      50 ->
        if attempts > 1,
          do: notify_until_connected(conn, channel, node, attempts - 1),
          else: flunk("strategy never connected to #{node}")
    end
  end

  test "requires a channel name" do
    state = %State{
      topology: :test,
      connect: {__MODULE__, :connect, [self()]},
      list_nodes: {__MODULE__, :list_nodes, []},
      config: @conn_opts
    }

    assert_raise ArgumentError, ~r/requires a :channel_name/, fn ->
      Strategy.init(state)
    end
  end

  test "announces this node with a signed heartbeat", %{channel: channel} do
    listener = start_supervised!({Postgrex.Notifications, @conn_opts}, id: :listener)
    {:ok, _ref} = Postgrex.Notifications.listen(listener, channel)

    # The first heartbeat can run before the connection is up; a short interval retries.
    start_strategy(channel_name: channel, heartbeat_interval: 100)

    payload = Strategy.heartbeat_payload(node())
    assert_receive {:notification, _, _, ^channel, ^payload}, 2_000
  end

  test "works with a channel that requires quoting", %{conn: conn} do
    channel = "123 oops-#{System.unique_integer([:positive])}"
    start_strategy(channel_name: channel, heartbeat_interval: :timer.hours(1))

    assert :ok = notify_until_connected(conn, channel, :"app@10.0.0.8")
  end

  test "connects to a node with a valid signature", %{channel: channel, conn: conn} do
    start_strategy(channel_name: channel, heartbeat_interval: :timer.hours(1))

    assert :ok = notify_until_connected(conn, channel, :"app@10.0.0.7")
  end

  test "never turns an unsigned or forged payload into a node", %{channel: channel, conn: conn} do
    start_strategy(channel_name: channel, heartbeat_interval: :timer.hours(1))
    :ok = notify_until_connected(conn, channel, :"app@10.0.0.1")

    [_name, valid_mac] = String.split(Strategy.heartbeat_payload(:"app@10.0.0.1"), "|")

    # Never written as an atom literal, so the atom exists only if the strategy made it.
    forged = "forged#{System.unique_integer([:positive])}@10.0.0.66"

    for payload <- [forged, "#{forged}|#{valid_mac}", "#{forged}|not-a-mac"],
        do: notify(conn, channel, payload)

    # NOTIFYs from one session arrive in order, so once this one lands the forged
    # ones have already been handled.
    :ok = notify_until_connected(conn, channel, :"app@10.0.0.2")
    assert_raise ArgumentError, fn -> String.to_existing_atom(forged) end
  end

  test "survives Postgres being unreachable", %{channel: channel} do
    pid = start_strategy(channel_name: channel, port: 1, heartbeat_interval: 50)

    Process.sleep(500)
    assert Process.alive?(pid)
  end

  test "starts and stays up while Postgres accepts but never answers", %{channel: channel} do
    {:ok, socket} = :gen_tcp.listen(0, [:binary, active: false])
    {:ok, port} = :inet.port(socket)

    {micros, pid} = :timer.tc(fn -> start_strategy(channel_name: channel, port: port) end)

    assert micros < 1_000_000
    Process.sleep(200)
    assert Process.alive?(pid)
  end

  test "doubles the backoff for a failing peer up to max_backoff",
       %{channel: channel, conn: conn} do
    pid = start_strategy(channel_name: channel, heartbeat_interval: 20, max_backoff: 80)
    node = :"down@10.0.0.10"

    for expected <- [20, 40, 80, 80] do
      # notify_until_connected keeps resending through the backoff window.
      :ok = notify_until_connected(conn, channel, node)

      # Settled once the attempt's result replaced the in-flight entry.
      :ok =
        wait_until(fn ->
          peer = :sys.get_state(pid).meta.peers[node]
          peer.retry_at - System.monotonic_time(:millisecond) <= expected
        end)

      assert %{backoff: ^expected} = :sys.get_state(pid).meta.peers[node]
    end
  end

  test "backs off from a failing peer and warns about it once", %{channel: channel, conn: conn} do
    log =
      capture_log(fn ->
        pid = start_strategy(channel_name: channel, heartbeat_interval: :timer.hours(1))

        :ok = notify_until_connected(conn, channel, :"down@10.0.0.9")

        for _ <- 1..5,
            do: notify(conn, channel, Strategy.heartbeat_payload(:"down@10.0.0.9"))

        :ok = notify_until_connected(conn, channel, :"app@10.0.0.3")
        :sys.get_state(pid)
      end)

    refute_received {:connect, :"down@10.0.0.9"}
    assert [_once] = Regex.scan(~r/unable to connect to :"down@10\.0\.0\.9"/, log)
  end

  test "summarises invalid payloads at most once per interval, truncated",
       %{channel: channel, conn: conn} do
    pid =
      start_strategy(
        channel_name: channel,
        heartbeat_interval: :timer.hours(1),
        invalid_log_interval: :timer.minutes(1)
      )

    :ok = notify_until_connected(conn, channel, :"app@10.0.0.4")

    long = String.duplicate("x", 1_000)

    log =
      capture_log(fn ->
        for payload <- [long, "a|b", "c"], do: notify(conn, channel, payload)
        :ok = notify_until_connected(conn, channel, :"app@10.0.0.5")
        send(pid, :heartbeat)
        :sys.get_state(pid)

        notify(conn, channel, "d")
        :ok = notify_until_connected(conn, channel, :"app@10.0.0.6")
        send(pid, :heartbeat)
        :sys.get_state(pid)
      end)

    assert [_once] = Regex.scan(~r/ignored \d+ heartbeat/, log)
    assert log =~ "ignored 3 heartbeat(s) without a valid signature"
    refute log =~ String.duplicate("x", 81)
  end
end
