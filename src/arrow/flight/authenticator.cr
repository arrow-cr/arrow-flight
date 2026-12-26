require "base64"
require "digest/sha256"
require "random/secure"
require "sync"
require "./protobuf"

module Arrow
  module Flight
    # Checks user names and passwords, and issues bearer tokens for the calls that follow.
    #
    # Pass one to `FlightServer.new` to support the `Handshake` of every Flight implementation,
    # as well as `authorization: Basic` headers sent with each call.
    #
    # ```
    # auth = Arrow::Flight::BasicAuthenticator.new do |user, password|
    #   expected = password_hashes[user]? || Crypto::Bcrypt::Password.create("")
    #   Arrow::Flight::AuthContext.new(user) if expected.verify(password)
    # end
    # server = Arrow::Flight::FlightServer.new(my_service, authenticator: auth)
    # ```
    #
    # NOTE: Compare secrets with `Crypto::Subtle.constant_time_compare`, or as hashes made for
    # passwords. `==` takes the longer the more of a guess is right.
    class BasicAuthenticator
      # Time after which a token that was not used becomes invalid.
      getter token_ttl : Time::Span

      private record Session, context : AuthContext, expires_at : Time::Instant

      # Tokens are dropped, oldest first, beyond this number.
      private MAX_SESSIONS = 100_000

      # Creates a `BasicAuthenticator`. The block returns the `AuthContext` of a user, or `nil`
      # to reject the credentials.
      def initialize(@token_ttl : Time::Span = 1.hour, &@verify : String, String -> AuthContext?)
        @mutex = Sync::Mutex.new
        # By the hash of the token: how long it takes to look one up tells nothing about others
        @sessions = {} of Bytes => Session
      end

      # Returns a new bearer token for the credentials, or `nil` if they are wrong.
      def login(user : String, password : String) : String?
        context = @verify.call(user, password)
        return nil unless context
        token = Random::Secure.urlsafe_base64(32)
        now = Time.instant
        @mutex.synchronize do
          # Insertion order is expiration order: renewed sessions are reinserted
          while (oldest = @sessions.first_value?) && (oldest.expires_at <= now || @sessions.size >= MAX_SESSIONS)
            @sessions.shift
          end
          @sessions[digest(token)] = Session.new(context, now + @token_ttl)
        end
        token
      end

      # Invalidates `token`.
      def logout(token : String) : Nil
        @mutex.synchronize { @sessions.delete(digest(token)) }
      end

      # Identifies the caller of an RPC from its request headers: a bearer token, a token from a
      # payload-based handshake (`auth-token-bin`), or user name and password. If a client sends
      # several of these, one valid is enough.
      def authenticate(headers : Hash(String, String)) : AuthContext?
        if (value = headers["authorization"]?) && (context = authorize(value))
          return context
        end
        if token = headers["auth-token-bin"]?
          bytes = Base64.decode(token) rescue return nil
          session(String.new(bytes))
        end
      end

      private def authorize(value : String) : AuthContext?
        scheme, _, credentials = value.partition(' ')
        case scheme.downcase
        when "bearer" then session(credentials.strip)
        when "basic"
          user, password = BasicAuthenticator.decode_basic(credentials) || return nil
          @verify.call(user, password)
        end
      end

      # :nodoc:
      def self.decode_basic(credentials : String) : {String, String}?
        user, separator, password = Base64.decode_string(credentials.strip).partition(':')
        separator.empty? ? nil : {user, password}
      rescue Base64::Error
        nil
      end

      # Leaves out tokens and users.
      def inspect(io : IO) : Nil
        io << "#<" << self.class << '>'
      end

      # :ditto:
      def pretty_print(pp : PrettyPrint) : Nil
        pp.text(inspect)
      end

      private def digest(token : String) : Bytes
        Digest::SHA256.digest(token)
      end

      private def session(token : String) : AuthContext?
        key = digest(token)
        @mutex.synchronize do
          found = @sessions.delete(key)
          return nil unless found
          now = Time.instant
          return nil if found.expires_at <= now
          @sessions[key] = Session.new(found.context, now + @token_ttl)
          found.context
        end
      end
    end
  end
end
