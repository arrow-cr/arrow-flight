require "openssl"
require "./tls_transport"

module Arrow
  module Flight
    # :nodoc:
    lib LibFlightTls
      alias PasswordCallback = LibC::Char*, LibC::Int, LibC::Int, Void* -> LibC::Int
      SSL_CTRL_CHAIN_CERT = 89

      fun bio_new_mem_buf = BIO_new_mem_buf(data : UInt8*, len : LibC::Int) : LibCrypto::Bio*
      fun pem_read_bio_x509 = PEM_read_bio_X509(bio : LibCrypto::Bio*, x : LibCrypto::X509*, callback : PasswordCallback, data : Void*) : LibCrypto::X509
      fun x509_store_new = X509_STORE_new : LibCrypto::X509_STORE
      fun ssl_ctx_set_cert_store = SSL_CTX_set_cert_store(ctx : LibSSL::SSLContext, store : LibCrypto::X509_STORE) : Void
      fun ssl_ctx_use_certificate = SSL_CTX_use_certificate(ctx : LibSSL::SSLContext, cert : LibCrypto::X509) : LibC::Int
      fun ssl_ctx_use_private_key = SSL_CTX_use_PrivateKey(ctx : LibSSL::SSLContext, key : Void*) : LibC::Int
      fun ssl_ctx_check_private_key = SSL_CTX_check_private_key(ctx : LibSSL::SSLContext) : LibC::Int
    end

    # A C function can be bound more than once only with the same types. The `openssl_ext` shard,
    # which `nats` depends on, has a type of its own for keys. It may be required after this
    # file, so what to bind can only be decided once everything is.
    macro finished
      # :nodoc:
      lib LibFlightTls
        {% if LibCrypto.has_constant?("EvpPKey") %}
          alias PrivateKey = LibCrypto::EvpPKey
        {% else %}
          alias PrivateKey = Void
        {% end %}

        # In a macro, a literal `fun` would need an `end`
        {{ "fun".id }} pem_read_bio_private_key = PEM_read_bio_PrivateKey(bio : LibCrypto::Bio*, x : PrivateKey**, callback : PasswordCallback, data : Void*) : PrivateKey*
        {{ "fun".id }} evp_pkey_free = EVP_PKEY_free(key : PrivateKey*)
      end
    end

    # Creates TLS contexts from certificates and keys held in memory.
    module TlsContext
      # OpenSSL would prompt on the terminal for the password of an encrypted key.
      private NO_PASSWORD = LibFlightTls::PasswordCallback.new { |_buffer, _size, _writing, _data| 0 }

      # Creates a client context.
      #
      # - *root_certificates*: PEM certificates to trust instead of those of the system.
      # - *certificate_chain*, *private_key*: PEM client certificate (followed by intermediates)
      #   and its key, for servers that ask for one.
      # - *verify*: whether to verify the server's certificate at all.
      #
      # ```
      # tls = Arrow::Flight::TlsContext.client(root_certificates: File.read("ca.pem"))
      # client = Arrow::Flight::FlightClient.connect("db.example.com", 443, tls_context: tls)
      # ```
      def self.client(
        root_certificates : String? = nil,
        certificate_chain : String? = nil,
        private_key : String? = nil,
        verify : Bool = true,
      ) : OpenSSL::SSL::Context::Client
        context = OpenSSL::SSL::Context::Client.new
        context.verify_mode = OpenSSL::SSL::VerifyMode::NONE unless verify
        trust(context, root_certificates) if root_certificates
        if certificate_chain || private_key
          unless certificate_chain && private_key
            raise ArgumentError.new("A TLS client certificate requires both a certificate chain and a private key")
          end
          identify(context, certificate_chain, private_key)
        end
        context
      end

      private def self.trust(context : OpenSSL::SSL::Context, pem : String) : Nil
        store = LibFlightTls.x509_store_new
        # The context owns the store from here on
        LibFlightTls.ssl_ctx_set_cert_store(context, store)
        each_certificate(pem) do |certificate|
          raise OpenSSL::Error.new("X509_STORE_add_cert") unless LibCrypto.x509_store_add_cert(store, certificate) == 1
        end
      end

      private def self.identify(context : OpenSSL::SSL::Context, chain : String, private_key : String) : Nil
        leaf = true
        each_certificate(chain) do |certificate|
          if leaf
            leaf = false
            raise OpenSSL::Error.new("SSL_CTX_use_certificate") unless LibFlightTls.ssl_ctx_use_certificate(context, certificate) == 1
          else
            # A larg of 1 makes the context take its own reference
            added = LibSSL.ssl_ctx_ctrl(context, LibFlightTls::SSL_CTRL_CHAIN_CERT, 1, certificate.as(Void*))
            raise OpenSSL::Error.new("SSL_CTX_add1_chain_cert") unless added == 1
          end
        end

        with_pem(private_key) do |bio|
          key = LibFlightTls.pem_read_bio_private_key(bio, nil, NO_PASSWORD, nil)
          raise OpenSSL::Error.new("Invalid PEM private key") if key.null?
          begin
            raise OpenSSL::Error.new("SSL_CTX_use_PrivateKey") unless LibFlightTls.ssl_ctx_use_private_key(context, key) == 1
          ensure
            LibFlightTls.evp_pkey_free(key)
          end
        end
        unless LibFlightTls.ssl_ctx_check_private_key(context) == 1
          raise OpenSSL::Error.new("The private key does not belong to the certificate")
        end
      end

      private def self.each_certificate(pem : String, & : LibCrypto::X509 ->) : Nil
        count = 0
        with_pem(pem) do |bio|
          loop do
            certificate = LibFlightTls.pem_read_bio_x509(bio, nil, NO_PASSWORD, nil)
            break if certificate.null?
            count += 1
            begin
              yield certificate
            ensure
              LibCrypto.x509_free(certificate)
            end
          end
        end
        # Reaching the end leaves an error in the queue, like invalid data does
        if count == 0 || count < pem.scan(/-----BEGIN (?:TRUSTED |X509 )?CERTIFICATE-----/).size
          raise OpenSSL::Error.new("Invalid PEM certificate")
        end
        LibFlightTls.err_clear_error
      end

      private def self.with_pem(pem : String, & : LibCrypto::Bio* ->) : Nil
        LibFlightTls.err_clear_error
        bio = LibFlightTls.bio_new_mem_buf(pem, pem.bytesize)
        raise OpenSSL::Error.new("BIO_new_mem_buf") if bio.null?
        begin
          yield bio
        ensure
          LibCrypto.BIO_free(bio)
        end
      end
    end
  end
end
