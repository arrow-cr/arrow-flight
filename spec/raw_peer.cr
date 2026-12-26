require "./spec_helper"

# Minimal raw HTTP/2 client for driving `FlightServer` with arbitrary frames.
class RawPeer
  alias H2 = Arrow::Flight::H2Grpc
  alias Flight = Arrow::Flight

  getter socket : TCPSocket
  getter decoder = H2::Hpack::Decoder.new

  def self.open(port : Int32, **options, &)
    peer = new(port, **options)
    begin
      yield peer
    ensure
      peer.socket.close
    end
  end

  def initialize(port : Int32, initial_window : UInt32 = 65_535_u32)
    @socket = TCPSocket.new("127.0.0.1", port)
    @socket.read_timeout = 10.seconds
    @socket.write_timeout = 10.seconds
    @socket.write(H2::PREFACE)
    H2.write_settings(@socket, initial_window: initial_window)
  end

  def headers(path : String, extra : Hash(String, String) = {} of String => String) : Bytes
    H2::Hpack.encode_headers([
      {":method", "POST"}, {":scheme", "http"}, {":path", path}, {":authority", "spec"},
      {"content-type", "application/grpc"}, {"te", "trailers"},
    ] + extra.to_a)
  end

  def frame(type : UInt8, flags : UInt8, stream_id : UInt32, payload : Bytes = Bytes.empty) : Nil
    H2.write_frame(@socket, type, flags, stream_id, payload)
  end

  def call(stream_id : UInt32, path : String, message : Bytes, extra : Hash(String, String) = {} of String => String) : Nil
    frame(H2::FRAME_HEADERS, H2::FLAG_END_HEADERS, stream_id, headers(path, extra))
    frame(H2::FRAME_DATA, H2::FLAG_END_STREAM, stream_id, H2.encode_grpc_message(message))
  end

  def info(stream_id : UInt32, name : String) : Nil
    call(stream_id, Flight::PATH_GET_FLIGHT_INFO, Flight::FlightDescriptor.for_path([name]).to_proto)
  end

  # Reads frames until the block returns a truthy value (returned) or the server disconnects (`nil`).
  def read_until(&)
    while frame = H2.read_frame(@socket)
      if result = yield frame
        return result
      end
    end
    nil
  rescue IO::Error
    nil
  end

  def await_status(stream_id : UInt32) : String?
    read_until do |f|
      f.type == H2::FRAME_HEADERS && f.stream_id == stream_id ? @decoder.decode(f.payload)["grpc-status"]? : nil
    end
  end

  def await_reset(stream_id : UInt32) : UInt32?
    read_until do |f|
      f.type == H2::FRAME_RST_STREAM && f.stream_id == stream_id ? IO::ByteFormat::BigEndian.decode(UInt32, f.payload) : nil
    end
  end

  def await_goaway : UInt32?
    read_until do |f|
      f.type == H2::FRAME_GOAWAY ? IO::ByteFormat::BigEndian.decode(UInt32, f.payload[4, 4]) : nil
    end
  end

  # Waits until the server has processed everything sent so far.
  def sync : Bool
    frame(H2::FRAME_PING, 0_u8, 0_u32, "specsync".to_slice)
    !read_until { |f| f.type == H2::FRAME_PING && f.ack? && f.payload == "specsync".to_slice }.nil?
  end
end
