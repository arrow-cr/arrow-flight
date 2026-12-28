require "./spec_helper"

# Bindings of the `openssl_ext` shard for functions that `Arrow::Flight` binds as well.
private OPENSSL_EXT = <<-CRYSTAL
  lib LibCrypto
    struct EvpPKey
      type : LibC::Int
    end

    alias PasswordCallback = (LibC::Char*, LibC::Int, LibC::Int, Void*) -> LibC::Int
    fun evp_pkey_free = EVP_PKEY_free(pkey : EvpPKey*)
    fun pem_read_bio_private_key = PEM_read_bio_PrivateKey(bp : Bio*, x : EvpPKey**, cb : PasswordCallback, u : Void*) : EvpPKey*
    fun pem_read_bio_x509 = PEM_read_bio_X509(bp : Bio*, x : X509*, cb : PasswordCallback, u : Void*) : X509
    fun x509_store_new = X509_STORE_new : X509_STORE
    fun err_clear_error = ERR_clear_error
  end
  CRYSTAL

private def run(program : String) : String
  output = IO::Memory.new
  Process.run(
    ENV["CRYSTAL"]? || "crystal", ["eval", "--no-color", program],
    output: output, error: output, chdir: File.dirname(__DIR__))
  output.to_s
end

describe "Arrow::Flight beside openssl_ext" do
  flight = %(require "./src/arrow-flight")
  openssl_ext = %(require "openssl"\n#{OPENSSL_EXT})

  {
    "alone"              => [flight],
    "required before it" => [flight, openssl_ext],
    "required after it"  => [openssl_ext, flight],
  }.each do |order, parts|
    it "compiles #{order}" do
      program = parts + [%(Arrow::Flight::TlsContext.client(certificate_chain: "", private_key: ""))]
      # Past the compiler, up to the empty certificate
      run(program.join('\n')).should contain("Invalid PEM certificate")
    end
  end
end
