require "socket"

# TCP proxy that behaves like a bad network: it delays data, passes it on in small pieces, stops
# passing it on, or resets connections.
class FaultProxy
  # What happens to the bytes of one direction of a connection.
  record Faults,
    # Longest pause before a piece is passed on.
    delay : Time::Span = Time::Span.zero,
    # Largest piece passed on at once.
    piece : Int32 = 65_536,
    # Bytes after which nothing is passed on any more, while the connection stays open.
    silent_after : Int64? = nil,
    # Bytes after which the connection is reset.
    reset_after : Int64? = nil

  getter port : Int32
  # Number of connections accepted so far.
  getter connections = Atomic(Int32).new(0)

  @sockets = [] of TCPSocket
  @mutex = Sync::Mutex.new

  # The block chooses the faults of a connection by its index and direction.
  def initialize(@target_port : Int32, @random = Random.new(1), &@faults : Int32, Symbol -> Faults)
    @server = TCPServer.new("127.0.0.1", 0)
    @port = @server.local_address.port
    # A real network does not wait for the application
    @context = Fiber::ExecutionContext::Parallel.new("fault-proxy", 2)
    @context.spawn { accept }
  end

  def close : Nil
    @server.close
    @mutex.synchronize { @sockets.each { |socket| socket.close rescue nil } }
  end

  private def accept : Nil
    while client = @server.accept?
      index = @connections.add(1)
      begin
        upstream = TCPSocket.new("127.0.0.1", @target_port)
        # Fails if the peer has already reset the connection
        {client, upstream}.each { |socket| socket.tcp_nodelay = true; socket.sync = true }
      rescue IO::Error
        client.close
        upstream.try(&.close)
        next
      end
      @mutex.synchronize { @sockets.reject!(&.closed?).concat([client, upstream]) }
      connect(client, upstream, index)
    end
  end

  private def connect(client : TCPSocket, upstream : TCPSocket, index : Int32) : Nil
    finished = Channel(Nil).new(2)
    start(client, upstream, @faults.call(index, :upload), finished)
    start(upstream, client, @faults.call(index, :download), finished)
    @context.spawn do
      2.times { finished.receive }
      client.close
      upstream.close
    end
  end

  private def start(source : TCPSocket, target : TCPSocket, faults : Faults, finished : Channel(Nil)) : Nil
    random = Random.new(@random.rand(UInt32))
    @context.spawn do
      pump(source, target, faults, random)
      finished.send(nil)
    end
  end

  private def pump(source : TCPSocket, target : TCPSocket, faults : Faults, random : Random) : Nil
    buffer = Bytes.new(65_536)
    total = 0_i64
    while (count = source.read(buffer)) > 0
      rest = buffer[0, count]
      until rest.empty?
        size = {rest.size, faults.piece == 65_536 ? 65_536 : random.rand(1..faults.piece)}.min
        if (limit = faults.reset_after) && total + size > limit
          target.write(rest[0, (limit - total).to_i])
          {source, target}.each { |socket| socket.linger = 0; socket.close }
          return
        end
        total += size
        sleep faults.delay * random.rand unless faults.delay.zero?
        target.write(rest[0, size]) unless (limit = faults.silent_after) && total > limit
        rest += size
      end
    end
    target.close_write
  rescue IO::Error
    {source, target}.each { |socket| socket.close rescue nil }
  end
end
