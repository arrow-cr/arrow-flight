{% unless flag?(:win32) %}
  require "c/fcntl"
{% end %}
require "socket"
require "sync"

module Arrow
  module Flight
    # :nodoc:
    #
    # Sending half of a connection, for use from any execution context.
    #
    # A file descriptor belongs to the event loop of the context whose fibers wait for it, and one
    # fiber always waits to receive. A fiber of another context can only wait to send with a
    # descriptor of its own, so the first one that sends gets a duplicate. Connections that stay
    # within a context do without.
    #
    # Calls of `#write` must not overlap.
    class SocketSender
      {% unless flag?(:win32) %}
        # Not declared by the standard library.
        F_DUPFD_CLOEXEC = {{ flag?(:darwin) ? 67 : flag?(:freebsd) || flag?(:dragonfly) ? 17 : flag?(:openbsd) ? 10 : flag?(:netbsd) ? 12 : flag?(:solaris) ? 37 : 1030 }}
      {% end %}

      @duplicate : ::Socket?
      @mutex = Sync::Mutex.new
      @closed = false

      # Context in which `socket` is received from, or `nil` if it is none that could also send.
      @context : Fiber::ExecutionContext?

      # `socket` is received from in the current execution context, or by a fiber spawned there.
      def initialize(@socket : TCPSocket)
        context = Fiber::ExecutionContext.current
        # Fibers spawned in an isolated context run in another one
        @context = context unless context.is_a?(Fiber::ExecutionContext::Isolated)
        @socket.sync = true
      end

      def write(slice : Bytes) : Nil
        (@duplicate || own_socket).write(slice)
      end

      def write_timeout=(timeout : Time::Span?) : Nil
        @mutex.synchronize do
          @socket.write_timeout = timeout
          @duplicate.try(&.write_timeout=(timeout))
        end
      end

      # Closes the whole connection. Fibers waiting to send or to receive get an `IO::Error`.
      def close : Nil
        duplicate = @mutex.synchronize do
          @closed = true
          @duplicate
        end
        @socket.close rescue nil
        duplicate.try { |socket| socket.close rescue nil }
      end

      private def own_socket : ::Socket
        {% if flag?(:win32) %}
          @socket
        {% else %}
          return @socket if @context.same?(Fiber::ExecutionContext.current)
          @mutex.synchronize do
            raise IO::Error.new("Closed stream") if @closed
            @duplicate ||= duplicate
          end
        {% end %}
      end

      {% unless flag?(:win32) %}
        private def duplicate : ::Socket
          fd = LibC.fcntl(@socket.fd, F_DUPFD_CLOEXEC, 0)
          raise IO::Error.from_errno("Could not duplicate the socket") if fd == -1
          socket = ::Socket.new(fd, @socket.family, ::Socket::Type::STREAM, ::Socket::Protocol::TCP)
          socket.write_timeout = @socket.write_timeout
          socket
        end
      {% end %}
    end

    # :nodoc:
    #
    # Buffers what a `SocketSender` sends in plain text.
    class SendBuffer < IO
      include IO::Buffered

      def initialize(@sender : SocketSender, buffer_size : Int32 = 262_144)
        self.buffer_size = buffer_size
        self.sync = false
      end

      def unbuffered_write(slice : Bytes) : Nil
        @sender.write(slice)
      end

      def unbuffered_read(slice : Bytes) : Int32
        raise IO::Error.new("Not readable")
      end

      def unbuffered_flush : Nil
      end

      def unbuffered_rewind : Nil
        raise IO::Error.new("Can't rewind a socket")
      end

      def unbuffered_close : Nil
        @sender.close
      end
    end
  end
end
