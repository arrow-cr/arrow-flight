require "openssl"
require "sync"
require "./socket_sender"

module Arrow
  module Flight
    # :nodoc:
    #
    # OpenSSL entry points missing from the standard library's bindings.
    lib LibFlightTls
      fun bio_s_mem = BIO_s_mem : LibCrypto::BioMethod*
      fun bio_read = BIO_read(bio : LibCrypto::Bio*, data : UInt8*, len : LibC::Int) : LibC::Int
      fun bio_write = BIO_write(bio : LibCrypto::Bio*, data : UInt8*, len : LibC::Int) : LibC::Int
      fun err_clear_error = ERR_clear_error : Void
      fun ssl_set_connect_state = SSL_set_connect_state(ssl : LibSSL::SSL) : Void
      fun ssl_set_accept_state = SSL_set_accept_state(ssl : LibSSL::SSL) : Void
      fun ssl_do_handshake = SSL_do_handshake(ssl : LibSSL::SSL) : LibC::Int
    end

    # :nodoc:
    #
    # Full-duplex TLS over a socket.
    #
    # An OpenSSL `SSL` object must not be used by two threads at once, and its error queue is
    # per thread, so an operation must not be suspended and resumed elsewhere. HTTP/2 however
    # needs one fiber blocked reading while others write. Here the `SSL` object only ever talks
    # to memory BIOs, under `@ssl_mutex` and without suspending; ciphertext moves to and from
    # the socket outside of that lock.
    class TlsTransport < IO
      include IO::Buffered

      private CIPHERTEXT_BUFFER_BYTES = 65_536
      # Plaintext encrypted per hold of `@ssl_mutex`, which delays the reading fiber.
      private MAX_ENCRYPT_CHUNK = 131_072
      # `BIO_CTRL_PENDING`: bytes waiting in a memory BIO.
      private BIO_CTRL_PENDING = 10

      @ssl : LibSSL::SSL
      @rbio : LibCrypto::Bio*
      @wbio : LibCrypto::Bio*
      @ssl_mutex = Sync::Mutex.new
      # Held from encryption until the ciphertext is on the socket, keeping TLS records in order.
      @out_mutex = Sync::Mutex.new
      @in_cipher = Bytes.new(CIPHERTEXT_BUFFER_BYTES)
      @out_cipher = Bytes.new(MAX_ENCRYPT_CHUNK + 4096)
      @closed = Atomic(Bool).new(false)
      # A fiber is writing to, and possibly blocked on, the socket.
      @writing = Atomic(Bool).new(false)

      # Performs a client handshake, verifying the certificate against `hostname`. Raises
      # `IO::TimeoutError` if it is not complete at `deadline`, no matter how the server delays it.
      def self.connect(
        raw : TCPSocket,
        context : OpenSSL::SSL::Context::Client,
        hostname : String,
        deadline : Time::Instant? = nil,
      ) : TlsTransport
        transport = new(raw, context)
        transport.handshake_or_free(deadline) do
          transport.verify_hostname(hostname)
          LibFlightTls.ssl_set_connect_state(transport.ssl)
        end
        transport
      end

      # Performs a server handshake.
      def self.accept(raw : TCPSocket, context : OpenSSL::SSL::Context::Server) : TlsTransport
        transport = new(raw, context)
        transport.handshake_or_free { LibFlightTls.ssl_set_accept_state(transport.ssl) }
        transport
      end

      protected getter ssl : LibSSL::SSL

      # Sends ciphertext. Closing it ends the connection at once.
      getter sender : SocketSender

      # `@context` must outlive the `SSL` created from it.
      protected def initialize(@raw : TCPSocket, @context : OpenSSL::SSL::Context)
        @sender = SocketSender.new(@raw)
        @ssl = LibSSL.ssl_new(@context)
        raise OpenSSL::Error.new("SSL_new") if @ssl.null?
        @rbio = LibCrypto.BIO_new(LibFlightTls.bio_s_mem)
        @wbio = LibCrypto.BIO_new(LibFlightTls.bio_s_mem)
        # `ssl_free` releases both BIOs
        LibSSL.ssl_set_bio(@ssl, @rbio, @wbio)
        # Ciphertext is buffered here
        @raw.read_buffering = false
        self.sync = false
        self.buffer_size = 65_536
      end

      def finalize
        LibSSL.ssl_free(@ssl) unless @ssl.null?
      end

      protected def handshake_or_free(deadline : Time::Instant? = nil, &) : Nil
        yield
        until step("TLS handshake") { LibFlightTls.ssl_do_handshake(@ssl) }
          flush_ciphertext
          if deadline
            left = deadline - Time.instant
            raise IO::TimeoutError.new("TLS handshake timed out") unless left.positive?
            @raw.read_timeout = left
          end
          raise IO::EOFError.new("Connection closed during TLS handshake") unless feed_ciphertext
        end
        flush_ciphertext
      rescue ex
        # An alert telling the peer why may be pending
        flush_ciphertext rescue nil
        free
        raise ex
      ensure
        Arrow.keep_alive(self)
      end

      protected def verify_hostname(hostname : String) : Nil
        param = LibSSL.ssl_get0_param(@ssl)
        if ::Socket::IPAddress.valid?(hostname)
          unless LibCrypto.x509_verify_param_set1_ip_asc(param, hostname) == 1
            raise OpenSSL::Error.new("X509_VERIFY_PARAM_set1_ip_asc")
          end
        else
          LibSSL.ssl_ctrl(
            @ssl, LibSSL::SSLCtrl::SET_TLSEXT_HOSTNAME, LibSSL::TLSExt::NAMETYPE_host_name,
            hostname.to_unsafe.as(Pointer(Void))
          )
          unless LibCrypto.x509_verify_param_set1_host(param, hostname, 0) == 1
            raise OpenSSL::Error.new("X509_VERIFY_PARAM_set1_host")
          end
        end
      end

      # Certificate the peer presented (and the context verified), if any.
      def peer_certificate : OpenSSL::X509::Certificate?
        @ssl_mutex.synchronize do
          return nil if @ssl.null?
          raw_cert = LibSSL.ssl_get_peer_certificate(@ssl)
          return nil unless raw_cert
          begin
            OpenSSL::X509::Certificate.new(raw_cert)
          ensure
            LibCrypto.x509_free(raw_cert)
          end
        end
      ensure
        Arrow.keep_alive(self)
      end

      # Runs one OpenSSL operation. Returns its positive result, or `nil` if it needs more
      # ciphertext from the peer.
      private def step(name : String, & : -> LibC::Int) : Int32?
        @ssl_mutex.synchronize do
          raise IO::Error.new("Closed stream") if @ssl.null?
          LibFlightTls.err_clear_error
          ret = yield
          return ret if ret > 0
          return nil if LibSSL.ssl_get_error(@ssl, ret).want_read?
          raise OpenSSL::SSL::Error.new(@ssl, ret, name)
        end
      end

      # Moves ciphertext from the socket to OpenSSL. Returns `false` at the end of the stream.
      private def feed_ciphertext : Bool
        count = @raw.read(@in_cipher)
        return false if count == 0
        @ssl_mutex.synchronize do
          raise IO::Error.new("Closed stream") if @ssl.null?
          LibFlightTls.bio_write(@rbio, @in_cipher.to_unsafe, count)
        end
        true
      end

      # Moves ciphertext produced by OpenSSL to the socket.
      private def flush_ciphertext : Nil
        @out_mutex.synchronize { drain_ciphertext_locked }
      end

      private def drain_ciphertext_locked : Nil
        loop do
          count = @ssl_mutex.synchronize do
            raise IO::Error.new("Closed stream") if @ssl.null?
            next 0 if LibCrypto.BIO_ctrl(@wbio, BIO_CTRL_PENDING, 0, nil) == 0
            LibFlightTls.bio_read(@wbio, @out_cipher.to_unsafe, @out_cipher.size)
          end
          return if count <= 0
          @sender.write(@out_cipher[0, count])
        end
      end

      def unbuffered_read(slice : Bytes) : Int32
        return 0 if slice.empty?
        loop do
          count = @ssl_mutex.synchronize do
            raise IO::Error.new("Closed stream") if @ssl.null?
            LibFlightTls.err_clear_error
            ret = LibSSL.ssl_read(@ssl, slice.to_unsafe, slice.size)
            next ret if ret > 0
            case LibSSL.ssl_get_error(@ssl, ret)
            when .want_read?   then nil
            when .zero_return? then 0
            else                    raise OpenSSL::SSL::Error.new(@ssl, ret, "SSL_read")
            end
          end
          return count if count
          # Peers commonly close without the TLS-level close: HTTP/2 framing detects truncation
          return 0 unless feed_ciphertext
        end
      ensure
        Arrow.keep_alive(self)
      end

      def unbuffered_write(slice : Bytes) : Nil
        @writing.set(true)
        # Either this sees that the stream is closed, or `#close` sees that a fiber is writing
        raise IO::Error.new("Closed stream") if @closed.get
        @out_mutex.synchronize do
          until slice.empty?
            chunk = slice[0, Math.min(slice.size, MAX_ENCRYPT_CHUNK)]
            written = step("SSL_write") { LibSSL.ssl_write(@ssl, chunk.to_unsafe, chunk.size) }
            raise IO::Error.new("TLS renegotiation is not supported") unless written
            drain_ciphertext_locked
            slice += written
          end
        end
      ensure
        @writing.set(false)
        Arrow.keep_alive(self)
      end

      def unbuffered_flush : Nil
      end

      def unbuffered_rewind : Nil
        raise IO::Error.new("Can't rewind a TLS stream")
      end

      def closed? : Bool
        @closed.get
      end

      # Announces the end of the TLS stream if the socket accepts that without delay, then
      # closes the socket. Never waits for a peer that stopped reading.
      def close : Nil
        return if @closed.swap(true)
        # Also unblocks a fiber stuck writing
        @sender.close if @writing.get
        begin
          @sender.write_timeout = 100.milliseconds
          @out_mutex.synchronize do
            @ssl_mutex.synchronize { LibSSL.ssl_shutdown(@ssl) unless @ssl.null? }
            drain_ciphertext_locked
          end
        rescue IO::Error | OpenSSL::SSL::Error
        end
        @sender.close
        free
      ensure
        Arrow.keep_alive(self)
      end

      def unbuffered_close : Nil
        close
      end

      private def free : Nil
        @ssl_mutex.synchronize do
          LibSSL.ssl_free(@ssl) unless @ssl.null?
          @ssl = Pointer(Void).null.as(LibSSL::SSL)
          @rbio = Pointer(LibCrypto::Bio).null
          @wbio = Pointer(LibCrypto::Bio).null
        end
      end
    end
  end
end
