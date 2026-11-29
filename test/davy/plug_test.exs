defmodule Davy.PlugTest do
  use ExUnit.Case, async: true

  alias Davy.Backend.InMemory
  alias Davy.LockStore
  alias Davy.Test.ProbeAdapter
  alias Davy.Test.StreamingBackend
  alias Davy.Test.TenantBackend

  setup do
    InMemory.start()
    LockStore.ETS.reset()
    opts = Davy.Plug.init(backend: InMemory)
    {:ok, opts: opts}
  end

  defp call(conn, opts), do: Davy.Plug.call(conn, opts)
  defp conn(method, path), do: Plug.Test.conn(method, path)
  defp conn(method, path, body), do: Plug.Test.conn(method, path, body)

  defp get_range(path, spec, opts) do
    conn(:get, path)
    |> put_req_header("range", spec)
    |> call(opts)
  end

  # --- OPTIONS ---

  describe "OPTIONS" do
    test "returns DAV headers", %{opts: opts} do
      resp = conn(:options, "/") |> call(opts)

      assert resp.status == 200
      assert get_header(resp, "dav") == "1, 2"
      assert get_header(resp, "ms-author-via") == "DAV"
      assert "PROPFIND" in String.split(get_header(resp, "allow"), ", ")
      assert "LOCK" in String.split(get_header(resp, "allow"), ", ")
    end
  end

  # --- PUT + GET ---

  describe "PUT" do
    test "creates a new file", %{opts: opts} do
      resp =
        conn(:put, "/test.txt", "hello world")
        |> put_req_header("content-type", "text/plain")
        |> call(opts)

      assert resp.status == 201
      assert get_header(resp, "etag") != nil
    end

    test "overwrites an existing file", %{opts: opts} do
      conn(:put, "/test.txt", "v1") |> call(opts)
      resp = conn(:put, "/test.txt", "v2") |> call(opts)

      assert resp.status == 204
    end

    test "returns 409 when parent does not exist", %{opts: opts} do
      resp = conn(:put, "/no/such/file.txt", "data") |> call(opts)

      assert resp.status == 409
    end

    test "returns 413 when body exceeds max_buffered_put_bytes", _ do
      InMemory.start()
      LockStore.ETS.reset()
      opts = Davy.Plug.init(backend: InMemory, max_buffered_put_bytes: 1024)

      body = :crypto.strong_rand_bytes(2048)

      resp =
        conn(:put, "/too-big.bin", body)
        |> put_req_header("content-type", "application/octet-stream")
        |> call(opts)

      assert resp.status == 413
    end

    test "accepts a body exactly at the cap", _ do
      InMemory.start()
      LockStore.ETS.reset()
      opts = Davy.Plug.init(backend: InMemory, max_buffered_put_bytes: 1024)

      body = :crypto.strong_rand_bytes(1024)

      resp =
        conn(:put, "/exact.bin", body)
        |> put_req_header("content-type", "application/octet-stream")
        |> call(opts)

      assert resp.status == 201
    end
  end

  describe "PUT :read_timeout" do
    test "reads a buffered body with the configured timeout", _ do
      opts = Davy.Plug.init(backend: InMemory, read_timeout: 60_000)

      resp = conn(:put, "/a.txt", "data") |> ProbeAdapter.wrap() |> call(opts)

      assert resp.status == 201
      assert_received {:read_req_body, read_opts}
      assert read_opts[:read_timeout] == 60_000
    end

    test "reads a streamed body with the configured timeout", _ do
      StreamingBackend.start()
      opts = Davy.Plug.init(backend: StreamingBackend, read_timeout: 60_000)

      resp = conn(:put, "/a.txt", "data") |> ProbeAdapter.wrap() |> call(opts)

      assert resp.status == 201
      assert_received {:read_req_body, read_opts}
      assert read_opts[:read_timeout] == 60_000
    end

    test "defaults to the Plug.Conn.read_body/2 timeout", %{opts: opts} do
      conn(:put, "/a.txt", "data") |> ProbeAdapter.wrap() |> call(opts)

      assert_received {:read_req_body, read_opts}
      assert read_opts[:read_timeout] == 15_000
    end
  end

  describe "PUT (streaming backend)" do
    setup do
      StreamingBackend.start()
      LockStore.ETS.reset()
      opts = Davy.Plug.init(backend: StreamingBackend)
      {:ok, opts: opts}
    end

    test "creates a new file via the streaming callback", %{opts: opts} do
      resp =
        conn(:put, "/streamed.txt", "hello streamed world")
        |> put_req_header("content-type", "text/plain")
        |> call(opts)

      assert resp.status == 201
      segments = StreamingBackend.segments_for(["streamed.txt"])
      assert IO.iodata_to_binary(segments) == "hello streamed world"
    end

    test "feeds the body in bounded slices", %{opts: opts} do
      # 200 KiB body — the 64 KiB slice size should produce 4 segments
      # (3 × 64 KiB + 1 × 8 KiB).
      body = :crypto.strong_rand_bytes(200 * 1024)

      resp =
        conn(:put, "/large.bin", body)
        |> put_req_header("content-type", "application/octet-stream")
        |> call(opts)

      assert resp.status == 201
      segments = StreamingBackend.segments_for(["large.bin"])
      assert IO.iodata_to_binary(segments) == body
      assert length(segments) >= 2

      assert Enum.all?(segments, &(byte_size(&1) <= 64 * 1024)),
             "expected each segment to fit in the 64 KiB slice"
    end

    test "overwrites an existing file via streaming", %{opts: opts} do
      conn(:put, "/over.txt", "v1") |> call(opts)
      resp = conn(:put, "/over.txt", "v2-streamed-content") |> call(opts)

      assert resp.status == 204
    end
  end

  describe "GET" do
    test "returns file content", %{opts: opts} do
      conn(:put, "/test.txt", "hello world")
      |> put_req_header("content-type", "text/plain")
      |> call(opts)

      resp = conn(:get, "/test.txt") |> call(opts)

      assert resp.status == 200
      assert resp.resp_body == "hello world"
      assert get_header(resp, "content-type") == "text/plain"
      assert get_header(resp, "etag") != nil
    end

    test "returns 404 for missing file", %{opts: opts} do
      resp = conn(:get, "/nonexistent.txt") |> call(opts)

      assert resp.status == 404
    end

    test "returns 405 for collection", %{opts: opts} do
      resp = conn(:get, "/") |> call(opts)

      assert resp.status == 405
    end
  end

  describe "GET with Range" do
    setup %{opts: opts} do
      conn(:put, "/range.txt", "0123456789ABCDEF") |> call(opts)
      :ok
    end

    test "serves a closed range", %{opts: opts} do
      resp = get_range("/range.txt", "bytes=5-9", opts)

      assert resp.status == 206
      assert resp.resp_body == "56789"
      assert get_header(resp, "content-range") == "bytes 5-9/16"
      assert get_header(resp, "content-length") == "5"
      assert get_header(resp, "accept-ranges") == "bytes"
    end

    test "serves an open-ended range", %{opts: opts} do
      resp = get_range("/range.txt", "bytes=10-", opts)

      assert resp.status == 206
      assert resp.resp_body == "ABCDEF"
      assert get_header(resp, "content-range") == "bytes 10-15/16"
    end

    test "serves a suffix range", %{opts: opts} do
      resp = get_range("/range.txt", "bytes=-4", opts)

      assert resp.status == 206
      assert resp.resp_body == "CDEF"
      assert get_header(resp, "content-range") == "bytes 12-15/16"
    end

    test "serves the whole representation when the suffix is longer than it", %{opts: opts} do
      resp = get_range("/range.txt", "bytes=-99", opts)

      assert resp.status == 206
      assert resp.resp_body == "0123456789ABCDEF"
      assert get_header(resp, "content-range") == "bytes 0-15/16"
    end

    test "clamps a range that runs past the end", %{opts: opts} do
      resp = get_range("/range.txt", "bytes=12-99", opts)

      assert resp.status == 206
      assert resp.resp_body == "CDEF"
      assert get_header(resp, "content-range") == "bytes 12-15/16"
    end

    test "returns 416 when the first position is past the end", %{opts: opts} do
      resp = get_range("/range.txt", "bytes=100-200", opts)

      assert resp.status == 416
      assert get_header(resp, "content-range") == "bytes */16"
    end

    test "returns 416 for an open-ended range past the end", %{opts: opts} do
      resp = get_range("/range.txt", "bytes=100-", opts)

      assert resp.status == 416
      assert get_header(resp, "content-range") == "bytes */16"
    end

    test "returns 416 for a zero-length suffix", %{opts: opts} do
      resp = get_range("/range.txt", "bytes=-0", opts)

      assert resp.status == 416
    end

    test "returns 416 for any range on an empty file", %{opts: opts} do
      conn(:put, "/empty.txt", "") |> call(opts)

      assert get_range("/empty.txt", "bytes=0-", opts).status == 416
      assert get_range("/empty.txt", "bytes=-1", opts).status == 416
    end

    test "ignores a range whose last position precedes its first", %{opts: opts} do
      resp = get_range("/range.txt", "bytes=9-5", opts)

      assert resp.status == 200
      assert resp.resp_body == "0123456789ABCDEF"
    end

    test "ignores multi-range requests", %{opts: opts} do
      resp = get_range("/range.txt", "bytes=0-1,5-6", opts)

      assert resp.status == 200
      assert resp.resp_body == "0123456789ABCDEF"
    end

    test "ignores unparseable and unsupported ranges", %{opts: opts} do
      for spec <- ["bytes=", "bytes=-", "bytes=abc-def", "bytes=5", "items=0-1"] do
        assert get_range("/range.txt", spec, opts).status == 200
      end
    end

    test "HEAD reports the range without a body", %{opts: opts} do
      resp =
        conn(:head, "/range.txt")
        |> put_req_header("range", "bytes=5-9")
        |> call(opts)

      assert resp.status == 206
      assert resp.resp_body == ""
      assert get_header(resp, "content-range") == "bytes 5-9/16"
      assert get_header(resp, "content-length") == "5"
    end

    test "HEAD reports 416 for an unsatisfiable range", %{opts: opts} do
      resp =
        conn(:head, "/range.txt")
        |> put_req_header("range", "bytes=100-")
        |> call(opts)

      assert resp.status == 416
      assert resp.resp_body == ""
    end
  end

  describe "GET with Range and If-Range" do
    setup %{opts: opts} do
      conn(:put, "/range.txt", "0123456789ABCDEF") |> call(opts)
      etag = conn(:head, "/range.txt") |> call(opts) |> get_header("etag")
      {:ok, etag: etag}
    end

    defp get_range_if(path, spec, validator, opts) do
      conn(:get, path)
      |> put_req_header("range", spec)
      |> put_req_header("if-range", validator)
      |> call(opts)
    end

    test "serves the range while the ETag is current", %{opts: opts, etag: etag} do
      resp = get_range_if("/range.txt", "bytes=10-", etag, opts)

      assert resp.status == 206
      assert resp.resp_body == "ABCDEF"
      assert get_header(resp, "content-range") == "bytes 10-15/16"
    end

    test "serves the whole new content once the ETag is stale", %{opts: opts, etag: etag} do
      conn(:put, "/range.txt", "fedcba9876543210") |> call(opts)

      resp = get_range_if("/range.txt", "bytes=10-", etag, opts)

      assert resp.status == 200
      assert resp.resp_body == "fedcba9876543210"
      assert get_header(resp, "content-range") == nil
    end

    test "a stale ETag wins over a range the new content cannot satisfy",
         %{opts: opts, etag: etag} do
      conn(:put, "/range.txt", "short") |> call(opts)

      resp = get_range_if("/range.txt", "bytes=10-", etag, opts)

      assert resp.status == 200
      assert resp.resp_body == "short"
    end

    test "serves the whole content for a weak tag or a date", %{opts: opts, etag: etag} do
      last_modified = conn(:head, "/range.txt") |> call(opts) |> get_header("last-modified")

      for validator <- ["W/" <> etag, last_modified] do
        resp = get_range_if("/range.txt", "bytes=10-", validator, opts)

        assert resp.status == 200
        assert resp.resp_body == "0123456789ABCDEF"
      end
    end

    test "HEAD reports the whole content once the ETag is stale", %{opts: opts, etag: etag} do
      conn(:put, "/range.txt", "fedcba9876543210") |> call(opts)

      resp =
        conn(:head, "/range.txt")
        |> put_req_header("range", "bytes=10-")
        |> put_req_header("if-range", etag)
        |> call(opts)

      assert resp.status == 200
      assert get_header(resp, "content-length") == "16"
      assert get_header(resp, "content-range") == nil
    end
  end

  describe "GET (streaming backend)" do
    setup do
      StreamingBackend.start()
      opts = Davy.Plug.init(backend: StreamingBackend)
      conn(:put, "/streamed.txt", "0123456789ABCDEF") |> call(opts)
      {:ok, opts: opts}
    end

    test "streams the whole file", %{opts: opts} do
      resp = conn(:get, "/streamed.txt") |> call(opts)

      assert resp.status == 200
      assert resp.resp_body == "0123456789ABCDEF"
    end

    test "stops streaming when the peer stops reading", %{opts: opts} do
      resp =
        conn(:get, "/streamed.txt")
        |> ProbeAdapter.wrap(chunk_error: :timeout)
        |> call(opts)

      assert resp.state == :chunked
      assert resp.status == 200
    end

    test "streams a resolved range with a matching content-length", %{opts: opts} do
      resp = get_range("/streamed.txt", "bytes=-6", opts)

      assert resp.status == 206
      assert resp.resp_body == "ABCDEF"
      assert get_header(resp, "content-range") == "bytes 10-15/16"
      assert get_header(resp, "content-length") == "6"
    end

    test "returns 416 without consulting the backend", %{opts: opts} do
      resp = get_range("/streamed.txt", "bytes=16-", opts)

      assert resp.status == 416
      assert get_header(resp, "content-range") == "bytes */16"
    end
  end

  describe "GET (redirecting backend)" do
    setup do
      {:ok, opts: Davy.Plug.init(backend: Davy.Test.RedirectingBackend)}
    end

    test "sends the client to the address the backend gave", %{opts: opts} do
      conn(:put, "/test.txt", "hello world") |> call(opts)

      resp = conn(:get, "/test.txt") |> call(opts)

      assert resp.status == 302
      assert get_header(resp, "location") == "https://storage.example/test.txt"
      assert resp.resp_body == ""
    end

    test "answers HEAD from the resource, without a redirect", %{opts: opts} do
      conn(:put, "/test.txt", "hello world") |> call(opts)

      resp = conn(:head, "/test.txt") |> call(opts)

      assert resp.status == 200
      assert get_header(resp, "content-length") == "11"
    end

    test "still refuses a range outside the file itself", %{opts: opts} do
      conn(:put, "/test.txt", "hello world") |> call(opts)

      resp = get_range("/test.txt", "bytes=50-60", opts)

      assert resp.status == 416
    end
  end

  describe "HEAD" do
    test "returns headers without body", %{opts: opts} do
      conn(:put, "/test.txt", "hello")
      |> put_req_header("content-type", "text/plain")
      |> call(opts)

      resp = conn(:head, "/test.txt") |> call(opts)

      assert resp.status == 200
      assert resp.resp_body == ""
      assert get_header(resp, "content-type") == "text/plain"
    end
  end

  # --- MKCOL ---

  describe "MKCOL" do
    test "creates a collection", %{opts: opts} do
      resp = conn(:mkcol, "/newdir") |> call(opts)

      assert resp.status == 201
    end

    test "returns 409 when parent does not exist", %{opts: opts} do
      resp = conn(:mkcol, "/a/b") |> call(opts)

      assert resp.status == 409
    end

    test "returns 405 when resource already exists", %{opts: opts} do
      conn(:mkcol, "/dir") |> call(opts)
      resp = conn(:mkcol, "/dir") |> call(opts)

      assert resp.status == 405
    end
  end

  # --- DELETE ---

  describe "DELETE" do
    test "deletes a file", %{opts: opts} do
      conn(:put, "/test.txt", "data") |> call(opts)
      resp = conn(:delete, "/test.txt") |> call(opts)

      assert resp.status == 204

      get_resp = conn(:get, "/test.txt") |> call(opts)
      assert get_resp.status == 404
    end

    test "deletes a collection recursively", %{opts: opts} do
      conn(:mkcol, "/dir") |> call(opts)
      conn(:put, "/dir/file.txt", "data") |> call(opts)
      resp = conn(:delete, "/dir") |> call(opts)

      assert resp.status == 204

      assert (conn(:get, "/dir/file.txt") |> call(opts)).status == 404
    end

    test "returns 404 for nonexistent resource", %{opts: opts} do
      resp = conn(:delete, "/nope") |> call(opts)

      assert resp.status == 404
    end
  end

  # --- COPY ---

  describe "COPY" do
    test "returns 404 when the source does not exist", %{opts: opts} do
      resp =
        conn(:copy, "/missing.txt")
        |> put_req_header("destination", "/dest.txt")
        |> call(opts)

      assert resp.status == 404
    end

    test "copies a file", %{opts: opts} do
      conn(:put, "/src.txt", "data") |> call(opts)

      resp =
        conn(:copy, "/src.txt")
        |> put_req_header("destination", "/dest.txt")
        |> call(opts)

      assert resp.status == 201

      get_resp = conn(:get, "/dest.txt") |> call(opts)
      assert get_resp.status == 200
      assert get_resp.resp_body == "data"

      # Source still exists
      assert (conn(:get, "/src.txt") |> call(opts)).status == 200
    end

    test "copies with overwrite", %{opts: opts} do
      conn(:put, "/src.txt", "new") |> call(opts)
      conn(:put, "/dest.txt", "old") |> call(opts)

      resp =
        conn(:copy, "/src.txt")
        |> put_req_header("destination", "/dest.txt")
        |> put_req_header("overwrite", "T")
        |> call(opts)

      assert resp.status == 204
    end

    test "returns 412 with overwrite=F and existing destination", %{opts: opts} do
      conn(:put, "/src.txt", "data") |> call(opts)
      conn(:put, "/dest.txt", "existing") |> call(opts)

      resp =
        conn(:copy, "/src.txt")
        |> put_req_header("destination", "/dest.txt")
        |> put_req_header("overwrite", "F")
        |> call(opts)

      assert resp.status == 412
    end

    test "returns 400 without destination header", %{opts: opts} do
      conn(:put, "/src.txt", "data") |> call(opts)
      resp = conn(:copy, "/src.txt") |> call(opts)

      assert resp.status == 400
    end

    test "copies a collection recursively", %{opts: opts} do
      conn(:mkcol, "/srcdir") |> call(opts)
      conn(:put, "/srcdir/file.txt", "data") |> call(opts)

      resp =
        conn(:copy, "/srcdir")
        |> put_req_header("destination", "/destdir")
        |> call(opts)

      assert resp.status == 201

      get_resp = conn(:get, "/destdir/file.txt") |> call(opts)
      assert get_resp.status == 200
      assert get_resp.resp_body == "data"
    end
  end

  # --- MOVE ---

  describe "MOVE" do
    test "moves a file", %{opts: opts} do
      conn(:put, "/src.txt", "data") |> call(opts)

      resp =
        conn(:move, "/src.txt")
        |> put_req_header("destination", "/dest.txt")
        |> call(opts)

      assert resp.status == 201

      assert (conn(:get, "/dest.txt") |> call(opts)).status == 200
      assert (conn(:get, "/src.txt") |> call(opts)).status == 404
    end

    test "strips the mount point from the destination only once", %{opts: opts} do
      conn(:mkcol, "/david") |> call(opts)
      conn(:mkcol, "/dav") |> call(opts)
      conn(:put, "/a.txt", "a") |> call(opts)
      conn(:put, "/b.txt", "b") |> call(opts)

      mounted = fn conn -> %{conn | script_name: ["dav"]} end

      resp =
        conn(:move, "/a.txt")
        |> mounted.()
        |> put_req_header("destination", "http://example.com/dav/david/a.txt")
        |> call(opts)

      assert resp.status == 201
      assert (conn(:get, "/david/a.txt") |> call(opts)).status == 200

      resp =
        conn(:move, "/b.txt")
        |> mounted.()
        |> put_req_header("destination", "/dav/dav/b.txt")
        |> call(opts)

      assert resp.status == 201
      assert (conn(:get, "/dav/b.txt") |> call(opts)).status == 200
    end

    test "returns 404 when the source does not exist", %{opts: opts} do
      resp =
        conn(:move, "/missing.txt")
        |> put_req_header("destination", "/dest.txt")
        |> call(opts)

      assert resp.status == 404
    end

    test "prevents move to descendant of self", %{opts: opts} do
      conn(:mkcol, "/parent") |> call(opts)

      resp =
        conn(:move, "/parent")
        |> put_req_header("destination", "/parent/child")
        |> call(opts)

      assert resp.status == 403
    end
  end

  # --- PROPFIND ---

  describe "PROPFIND" do
    test "escapes XML metacharacters in names and content types", %{opts: opts} do
      conn(:put, "/Tom%20%26%20Jerry%20%3Cv2%3E.txt", "hi")
      |> put_req_header("content-type", "text/x-a&b")
      |> call(opts)

      resp =
        conn(:propfind, "/")
        |> put_req_header("depth", "1")
        |> call(opts)

      assert resp.status == 207
      assert {:ok, tree} = Davy.XML.parse(resp.resp_body)

      assert "/Tom%20%26%20Jerry%20%3Cv2%3E.txt" in texts_of(tree, "href")
      assert "Tom & Jerry <v2>.txt" in texts_of(tree, "displayname")
      assert "text/x-a&b" in texts_of(tree, "getcontenttype")
    end

    test "percent-encodes URL delimiters in hrefs", %{opts: opts} do
      conn(:put, "/Report%20%231%3F%20a%3Ab.txt", "hi")
      |> call(opts)

      resp =
        conn(:propfind, "/")
        |> put_req_header("depth", "1")
        |> call(opts)

      assert {:ok, tree} = Davy.XML.parse(resp.resp_body)
      assert "/Report%20%231%3F%20a%3Ab.txt" in texts_of(tree, "href")
      assert "Report #1? a:b.txt" in texts_of(tree, "displayname")

      followed = conn(:get, "/Report%20%231%3F%20a%3Ab.txt") |> call(opts)
      assert followed.status == 200
      assert followed.resp_body == "hi"
    end

    test "returns properties for a file (allprop, empty body)", %{opts: opts} do
      conn(:put, "/test.txt", "hello")
      |> put_req_header("content-type", "text/plain")
      |> call(opts)

      resp =
        conn(:propfind, "/test.txt")
        |> put_req_header("depth", "0")
        |> call(opts)

      assert resp.status == 207
      assert get_header(resp, "content-type") =~ "application/xml"

      body = resp.resp_body
      assert body =~ "multistatus"
      assert body =~ "getcontentlength"
      assert body =~ "resourcetype"
      assert body =~ "getetag"
    end

    test "returns properties for a collection with depth 1", %{opts: opts} do
      conn(:mkcol, "/dir") |> call(opts)
      conn(:put, "/dir/a.txt", "aaa") |> call(opts)
      conn(:put, "/dir/b.txt", "bbb") |> call(opts)

      resp =
        conn(:propfind, "/dir")
        |> put_req_header("depth", "1")
        |> call(opts)

      assert resp.status == 207
      body = resp.resp_body
      # Should have responses for /dir, /dir/a.txt, /dir/b.txt
      assert length(String.split(body, "<D:response>")) - 1 == 3
    end

    test "handles propname request", %{opts: opts} do
      conn(:put, "/test.txt", "data") |> call(opts)

      propfind_body = """
      <?xml version="1.0" encoding="utf-8"?>
      <D:propfind xmlns:D="DAV:">
        <D:propname/>
      </D:propfind>
      """

      resp =
        conn(:propfind, "/test.txt", propfind_body)
        |> put_req_header("depth", "0")
        |> put_req_header("content-type", "application/xml")
        |> call(opts)

      assert resp.status == 207
      assert resp.resp_body =~ "resourcetype"
    end

    test "handles specific property request", %{opts: opts} do
      conn(:put, "/test.txt", "data") |> call(opts)

      propfind_body = """
      <?xml version="1.0" encoding="utf-8"?>
      <D:propfind xmlns:D="DAV:">
        <D:prop>
          <D:getcontentlength/>
          <D:getetag/>
          <D:nonexistent/>
        </D:prop>
      </D:propfind>
      """

      resp =
        conn(:propfind, "/test.txt", propfind_body)
        |> put_req_header("depth", "0")
        |> put_req_header("content-type", "application/xml")
        |> call(opts)

      assert resp.status == 207
      body = resp.resp_body
      assert body =~ "getcontentlength"
      assert body =~ "200 OK"
      assert body =~ "404 Not Found"
    end

    test "returns 403 for depth infinity when not allowed", %{opts: opts} do
      resp =
        conn(:propfind, "/")
        |> put_req_header("depth", "infinity")
        |> call(opts)

      assert resp.status == 403
    end

    test "handles namespace prefix variations", %{opts: opts} do
      conn(:put, "/test.txt", "data") |> call(opts)

      propfind_body = """
      <?xml version="1.0" encoding="utf-8"?>
      <propfind xmlns="DAV:">
        <prop>
          <getcontentlength/>
        </prop>
      </propfind>
      """

      resp =
        conn(:propfind, "/test.txt", propfind_body)
        |> put_req_header("depth", "0")
        |> put_req_header("content-type", "application/xml")
        |> call(opts)

      assert resp.status == 207
      assert resp.resp_body =~ "getcontentlength"
    end

    test "returns collection resourcetype for directories", %{opts: opts} do
      conn(:mkcol, "/dir") |> call(opts)

      resp =
        conn(:propfind, "/dir")
        |> put_req_header("depth", "0")
        |> call(opts)

      assert resp.status == 207
      assert resp.resp_body =~ "collection"
    end
  end

  describe "PROPFIND quota properties (RFC 4331)" do
    @quota_request """
    <?xml version="1.0" encoding="utf-8"?>
    <D:propfind xmlns:D="DAV:">
      <D:prop><D:quota-available-bytes/><D:quota-used-bytes/></D:prop>
    </D:propfind>
    """

    setup do
      {:ok, opts: Davy.Plug.init(backend: TenantBackend)}
    end

    test "reports the quota the backend put on the resource", %{opts: opts} do
      resp =
        conn(:propfind, "/", @quota_request)
        |> as_tenant("a")
        |> put_req_header("depth", "0")
        |> call(opts)

      assert resp.status == 207
      assert {:ok, tree} = Davy.XML.parse(resp.resp_body)
      assert texts_of(tree, "quota-available-bytes") == ["1000"]
      assert texts_of(tree, "quota-used-bytes") == ["24"]
      assert texts_of(tree, "status") == ["HTTP/1.1 200 OK"]
    end

    test "answers 404 for a resource without a quota", %{opts: opts} do
      conn(:put, "/a.txt", "data") |> as_tenant("a") |> call(opts)

      resp =
        conn(:propfind, "/a.txt", @quota_request)
        |> as_tenant("a")
        |> put_req_header("depth", "0")
        |> call(opts)

      assert {:ok, tree} = Davy.XML.parse(resp.resp_body)
      assert texts_of(tree, "status") == ["HTTP/1.1 404 Not Found"]
    end

    test "leaves the quota out of allprop", %{opts: opts} do
      resp =
        conn(:propfind, "/")
        |> as_tenant("a")
        |> put_req_header("depth", "0")
        |> call(opts)

      assert {:ok, tree} = Davy.XML.parse(resp.resp_body)
      assert texts_of(tree, "quota-available-bytes") == []
      assert texts_of(tree, "getlastmodified") != []
    end
  end

  # --- PROPPATCH ---

  describe "PROPPATCH" do
    test "sets properties", %{opts: opts} do
      conn(:put, "/test.txt", "data") |> call(opts)

      proppatch_body = """
      <?xml version="1.0" encoding="utf-8"?>
      <D:propertyupdate xmlns:D="DAV:">
        <D:set>
          <D:prop>
            <D:displayname>My File</D:displayname>
          </D:prop>
        </D:set>
      </D:propertyupdate>
      """

      resp =
        conn(:proppatch, "/test.txt", proppatch_body)
        |> put_req_header("content-type", "application/xml")
        |> call(opts)

      assert resp.status == 207
      assert resp.resp_body =~ "200 OK"
    end

    test "returns 404 for nonexistent resource", %{opts: opts} do
      proppatch_body = """
      <?xml version="1.0" encoding="utf-8"?>
      <D:propertyupdate xmlns:D="DAV:">
        <D:set>
          <D:prop>
            <D:displayname>Name</D:displayname>
          </D:prop>
        </D:set>
      </D:propertyupdate>
      """

      resp =
        conn(:proppatch, "/nonexistent", proppatch_body)
        |> put_req_header("content-type", "application/xml")
        |> call(opts)

      assert resp.status == 404
    end
  end

  # --- LOCK / UNLOCK ---

  describe "LOCK" do
    test "escapes XML metacharacters in the lock owner", %{opts: opts} do
      conn(:put, "/test.txt", "data") |> call(opts)

      lock_body = """
      <?xml version="1.0" encoding="utf-8"?>
      <D:lockinfo xmlns:D="DAV:">
        <D:lockscope><D:exclusive/></D:lockscope>
        <D:locktype><D:write/></D:locktype>
        <D:owner><D:href>Tom &amp; Jerry &lt;tj@example.com&gt;</D:href></D:owner>
      </D:lockinfo>
      """

      resp = conn(:lock, "/test.txt", lock_body) |> call(opts)

      assert resp.status == 200
      assert {:ok, tree} = Davy.XML.parse(resp.resp_body)

      assert {_, "owner", _, owner} = find_element(tree, "owner")
      assert texts_of({"DAV:", "owner", [], owner}, "href") == ["Tom & Jerry <tj@example.com>"]
    end

    test "creates an exclusive lock", %{opts: opts} do
      conn(:put, "/test.txt", "data") |> call(opts)

      lock_body = """
      <?xml version="1.0" encoding="utf-8"?>
      <D:lockinfo xmlns:D="DAV:">
        <D:lockscope><D:exclusive/></D:lockscope>
        <D:locktype><D:write/></D:locktype>
        <D:owner><D:href>user@example.com</D:href></D:owner>
      </D:lockinfo>
      """

      resp =
        conn(:lock, "/test.txt", lock_body)
        |> put_req_header("content-type", "application/xml")
        |> put_req_header("timeout", "Second-600")
        |> call(opts)

      assert resp.status == 200
      assert get_header(resp, "lock-token") =~ "opaquelocktoken:"
      assert resp.resp_body =~ "lockdiscovery"
      assert resp.resp_body =~ "exclusive"
    end

    test "fails and holds no lock when nothing can be created at the path", %{opts: opts} do
      lock_body = """
      <?xml version="1.0" encoding="utf-8"?>
      <D:lockinfo xmlns:D="DAV:">
        <D:lockscope><D:exclusive/></D:lockscope>
        <D:locktype><D:write/></D:locktype>
      </D:lockinfo>
      """

      resp = conn(:lock, "/missing/new.txt", lock_body) |> call(opts)

      assert resp.status == 409
      assert get_header(resp, "lock-token") == nil

      conn(:mkcol, "/missing") |> call(opts)
      assert (conn(:put, "/missing/new.txt", "data") |> call(opts)).status == 201
    end

    test "reports the timeout the lock store granted", _ do
      opts = Davy.Plug.init(backend: InMemory, lock_store: Davy.Test.ShortLockStore)
      conn(:put, "/test.txt", "data") |> call(opts)

      lock_body = """
      <?xml version="1.0" encoding="utf-8"?>
      <D:lockinfo xmlns:D="DAV:">
        <D:lockscope><D:exclusive/></D:lockscope>
        <D:locktype><D:write/></D:locktype>
      </D:lockinfo>
      """

      resp =
        conn(:lock, "/test.txt", lock_body)
        |> put_req_header("timeout", "Second-600")
        |> call(opts)

      assert resp.status == 200
      assert resp.resp_body =~ "Second-60<"
    end

    test "grants and refreshes a lock for no longer than :max_lock_timeout", _ do
      opts = Davy.Plug.init(backend: InMemory, max_lock_timeout: 120)
      conn(:put, "/test.txt", "data") |> call(opts)

      lock_body = """
      <?xml version="1.0" encoding="utf-8"?>
      <D:lockinfo xmlns:D="DAV:">
        <D:lockscope><D:exclusive/></D:lockscope>
        <D:locktype><D:write/></D:locktype>
      </D:lockinfo>
      """

      resp =
        conn(:lock, "/test.txt", lock_body)
        |> put_req_header("timeout", "Second-86400")
        |> call(opts)

      assert resp.resp_body =~ "Second-120<"
      token = get_header(resp, "lock-token")

      refreshed =
        conn(:lock, "/test.txt")
        |> put_req_header("if", "(#{token})")
        |> put_req_header("timeout", "Second-86400")
        |> call(opts)

      assert refreshed.status == 200
      assert refreshed.resp_body =~ "Second-120<"
      [{_token, lock}] = :ets.tab2list(LockStore.ETS)
      assert lock.timeout == 120
    end

    test "returns 423 when lock conflicts", %{opts: opts} do
      conn(:put, "/test.txt", "data") |> call(opts)

      lock_body = """
      <?xml version="1.0" encoding="utf-8"?>
      <D:lockinfo xmlns:D="DAV:">
        <D:lockscope><D:exclusive/></D:lockscope>
        <D:locktype><D:write/></D:locktype>
      </D:lockinfo>
      """

      # First lock succeeds
      conn(:lock, "/test.txt", lock_body)
      |> put_req_header("content-type", "application/xml")
      |> call(opts)

      # Second lock conflicts
      resp =
        conn(:lock, "/test.txt", lock_body)
        |> put_req_header("content-type", "application/xml")
        |> call(opts)

      assert resp.status == 423
    end

    test "creates lock on nonexistent resource (lock-null)", %{opts: opts} do
      lock_body = """
      <?xml version="1.0" encoding="utf-8"?>
      <D:lockinfo xmlns:D="DAV:">
        <D:lockscope><D:exclusive/></D:lockscope>
        <D:locktype><D:write/></D:locktype>
      </D:lockinfo>
      """

      resp =
        conn(:lock, "/new-file.txt", lock_body)
        |> put_req_header("content-type", "application/xml")
        |> call(opts)

      assert resp.status == 201
    end

    test "PUT requires lock token on locked resource", %{opts: opts} do
      conn(:put, "/test.txt", "data") |> call(opts)

      lock_body = """
      <?xml version="1.0" encoding="utf-8"?>
      <D:lockinfo xmlns:D="DAV:">
        <D:lockscope><D:exclusive/></D:lockscope>
        <D:locktype><D:write/></D:locktype>
      </D:lockinfo>
      """

      lock_resp =
        conn(:lock, "/test.txt", lock_body)
        |> put_req_header("content-type", "application/xml")
        |> call(opts)

      token =
        get_header(lock_resp, "lock-token")
        |> String.trim_leading("<")
        |> String.trim_trailing(">")

      # PUT without token should fail
      resp = conn(:put, "/test.txt", "new data") |> call(opts)
      assert resp.status == 423

      # PUT with token should succeed
      resp =
        conn(:put, "/test.txt", "new data")
        |> put_req_header("if", "(<#{token}>)")
        |> call(opts)

      assert resp.status == 204
    end
  end

  describe "LOCK with a backend lock_root" do
    @exclusive_lock """
    <?xml version="1.0" encoding="utf-8"?>
    <D:lockinfo xmlns:D="DAV:">
      <D:lockscope><D:exclusive/></D:lockscope>
      <D:locktype><D:write/></D:locktype>
      <D:owner><D:href>owner-of-the-lock</D:href></D:owner>
    </D:lockinfo>
    """

    setup do
      opts = Davy.Plug.init(backend: TenantBackend)
      conn(:mkcol, "/dir") |> as_tenant("a") |> call(opts)
      conn(:put, "/dir/b.txt", "data") |> as_tenant("a") |> call(opts)

      resp = conn(:lock, "/dir/b.txt", @exclusive_lock) |> as_tenant("a") |> call(opts)
      assert resp.status == 200

      {:ok, opts: opts}
    end

    test "still blocks the tenant that holds the lock", %{opts: opts} do
      resp = conn(:put, "/dir/b.txt", "new") |> as_tenant("a") |> call(opts)

      assert resp.status == 423
    end

    test "does not block the same path of another tenant", %{opts: opts} do
      resp = conn(:put, "/dir/b.txt", "new") |> as_tenant("b") |> call(opts)

      assert resp.status == 204
    end

    test "lets another tenant lock the same path", %{opts: opts} do
      resp = conn(:lock, "/dir/b.txt", @exclusive_lock) |> as_tenant("b") |> call(opts)

      assert resp.status == 200
    end

    test "does not show the lock to another tenant", %{opts: opts} do
      lockdiscovery = fn tenant ->
        resp =
          conn(:propfind, "/dir/b.txt")
          |> as_tenant(tenant)
          |> put_req_header("depth", "0")
          |> call(opts)

        resp.resp_body
      end

      assert lockdiscovery.("a") =~ "owner-of-the-lock"
      refute lockdiscovery.("b") =~ "owner-of-the-lock"
      refute lockdiscovery.("b") =~ "opaquelocktoken"
    end

    test "reports locked descendants by their request path", %{opts: opts} do
      resp = conn(:delete, "/dir") |> as_tenant("a") |> call(opts)

      assert resp.status == 207
      assert {:ok, tree} = Davy.XML.parse(resp.resp_body)
      assert texts_of(tree, "href") == ["/dir/b.txt"]
    end
  end

  describe "COPY and MOVE with locked members" do
    @member_lock """
    <?xml version="1.0" encoding="utf-8"?>
    <D:lockinfo xmlns:D="DAV:">
      <D:lockscope><D:exclusive/></D:lockscope>
      <D:locktype><D:write/></D:locktype>
    </D:lockinfo>
    """

    setup %{opts: opts} do
      for dir <- ["/locked", "/other"], do: conn(:mkcol, dir) |> call(opts)
      conn(:put, "/locked/doc.txt", "locked") |> call(opts)
      conn(:put, "/other/new.txt", "other") |> call(opts)

      resp = conn(:lock, "/locked/doc.txt", @member_lock) |> call(opts)
      assert resp.status == 200

      token = resp |> get_header("lock-token") |> String.trim("<") |> String.trim(">")
      {:ok, if_header: "(<#{token}>)"}
    end

    defp copy_or_move(method, source, destination) do
      conn(method, source)
      |> put_req_header("destination", destination)
      |> put_req_header("overwrite", "T")
    end

    defp exists?(path, opts), do: (conn(:propfind, path) |> call(opts)).status == 207

    test "refuses a MOVE that overwrites a collection with a locked member", %{opts: opts} do
      resp = copy_or_move(:move, "/other", "/locked") |> call(opts)

      assert resp.status == 207
      assert {:ok, tree} = Davy.XML.parse(resp.resp_body)
      assert texts_of(tree, "href") == ["/locked/doc.txt"]
      assert texts_of(tree, "status") == ["HTTP/1.1 423 Locked"]
      assert exists?("/locked/doc.txt", opts)
      assert exists?("/other/new.txt", opts)
    end

    test "refuses a COPY that overwrites a collection with a locked member", %{opts: opts} do
      resp = copy_or_move(:copy, "/other", "/locked") |> call(opts)

      assert resp.status == 207
      assert {:ok, tree} = Davy.XML.parse(resp.resp_body)
      assert texts_of(tree, "href") == ["/locked/doc.txt"]
      assert exists?("/locked/doc.txt", opts)
    end

    test "refuses a MOVE of a collection with a locked member", %{opts: opts} do
      resp = copy_or_move(:move, "/locked", "/moved") |> call(opts)

      assert resp.status == 207
      assert {:ok, tree} = Davy.XML.parse(resp.resp_body)
      assert texts_of(tree, "href") == ["/locked/doc.txt"]
      assert exists?("/locked/doc.txt", opts)
      refute exists?("/moved", opts)
    end

    test "overwrites a collection with a locked member by MOVE given the token", %{
      opts: opts,
      if_header: if_header
    } do
      resp =
        copy_or_move(:move, "/other", "/locked")
        |> put_req_header("if", if_header)
        |> call(opts)

      assert resp.status == 204
      assert exists?("/locked/new.txt", opts)
    end

    test "overwrites a collection with a locked member by COPY given the token", %{
      opts: opts,
      if_header: if_header
    } do
      resp =
        copy_or_move(:copy, "/other", "/locked")
        |> put_req_header("if", if_header)
        |> call(opts)

      assert resp.status == 204
      assert exists?("/locked/new.txt", opts)
    end

    test "moves a collection with a locked member given the token", %{
      opts: opts,
      if_header: if_header
    } do
      resp =
        copy_or_move(:move, "/locked", "/moved")
        |> put_req_header("if", if_header)
        |> call(opts)

      assert resp.status == 201
      assert exists?("/moved/doc.txt", opts)
    end

    test "copies a collection with a locked member without the token", %{opts: opts} do
      resp = copy_or_move(:copy, "/locked", "/copied") |> call(opts)

      assert resp.status == 201
      assert exists?("/copied/doc.txt", opts)
      assert exists?("/locked/doc.txt", opts)
    end
  end

  describe "LOCK and UNLOCK with a backend authorize_lock" do
    test "are refused with the backend's error, locking and creating nothing", %{opts: opts} do
      conn(:put, "/test.txt", "data") |> call(opts)
      read_only = Davy.Plug.init(backend: Davy.Test.ReadOnlyBackend)

      lock_body = """
      <?xml version="1.0" encoding="utf-8"?>
      <D:lockinfo xmlns:D="DAV:">
        <D:lockscope><D:exclusive/></D:lockscope>
        <D:locktype><D:write/></D:locktype>
      </D:lockinfo>
      """

      assert (conn(:lock, "/test.txt", lock_body) |> call(read_only)).status == 403
      assert (conn(:lock, "/new.txt", lock_body) |> call(read_only)).status == 403
      assert (conn(:get, "/new.txt") |> call(opts)).status == 404
      assert :ets.tab2list(LockStore.ETS) == []

      token = conn(:lock, "/test.txt", lock_body) |> call(opts) |> get_header("lock-token")

      unlock =
        conn(:unlock, "/test.txt") |> put_req_header("lock-token", token) |> call(read_only)

      assert unlock.status == 403
      assert (conn(:put, "/test.txt", "other") |> call(opts)).status == 423
    end
  end

  describe "locks of a resource that is gone" do
    @lock_body """
    <?xml version="1.0" encoding="utf-8"?>
    <D:lockinfo xmlns:D="DAV:">
      <D:lockscope><D:exclusive/></D:lockscope>
      <D:locktype><D:write/></D:locktype>
    </D:lockinfo>
    """

    defp lock_token(path, opts) do
      conn(:lock, path, @lock_body) |> call(opts) |> get_header("lock-token")
    end

    test "MOVE releases the locks on the source and below it", %{opts: opts} do
      conn(:mkcol, "/dir") |> call(opts)
      conn(:put, "/dir/a.txt", "data") |> call(opts)
      dir_token = lock_token("/dir", opts)
      file_token = lock_token("/dir/a.txt", opts)

      resp =
        conn(:move, "/dir")
        |> put_req_header("destination", "http://localhost/moved")
        |> put_req_header("if", "(#{dir_token}) (#{file_token})")
        |> call(opts)

      assert resp.status == 201

      # Another client, holding no token, can use the old names again.
      assert (conn(:mkcol, "/dir") |> call(opts)).status == 201
      assert (conn(:put, "/dir/a.txt", "other") |> call(opts)).status == 201
    end

    test "DELETE releases the locks on the resource and below it", %{opts: opts} do
      conn(:mkcol, "/dir") |> call(opts)
      conn(:put, "/dir/a.txt", "data") |> call(opts)
      dir_token = lock_token("/dir", opts)
      file_token = lock_token("/dir/a.txt", opts)

      resp =
        conn(:delete, "/dir")
        |> put_req_header("if", "(#{dir_token}) (#{file_token})")
        |> call(opts)

      assert resp.status == 204
      assert (conn(:mkcol, "/dir") |> call(opts)).status == 201
      assert (conn(:put, "/dir/a.txt", "other") |> call(opts)).status == 201
    end

    test "COPY leaves the locks on the source", %{opts: opts} do
      conn(:put, "/a.txt", "data") |> call(opts)
      lock_token("/a.txt", opts)

      resp =
        conn(:copy, "/a.txt")
        |> put_req_header("destination", "http://localhost/b.txt")
        |> call(opts)

      assert resp.status == 201
      assert (conn(:put, "/a.txt", "other") |> call(opts)).status == 423
    end
  end

  describe "UNLOCK" do
    test "releases a lock", %{opts: opts} do
      conn(:put, "/test.txt", "data") |> call(opts)

      lock_body = """
      <?xml version="1.0" encoding="utf-8"?>
      <D:lockinfo xmlns:D="DAV:">
        <D:lockscope><D:exclusive/></D:lockscope>
        <D:locktype><D:write/></D:locktype>
      </D:lockinfo>
      """

      lock_resp =
        conn(:lock, "/test.txt", lock_body)
        |> put_req_header("content-type", "application/xml")
        |> call(opts)

      lock_token = get_header(lock_resp, "lock-token")

      resp =
        conn(:unlock, "/test.txt")
        |> put_req_header("lock-token", lock_token)
        |> call(opts)

      assert resp.status == 204

      # Now PUT should work without token
      resp = conn(:put, "/test.txt", "new data") |> call(opts)
      assert resp.status == 204
    end

    test "returns 400 without lock-token header", %{opts: opts} do
      resp = conn(:unlock, "/test.txt") |> call(opts)
      assert resp.status == 400
    end

    test "returns 409 for unknown token", %{opts: opts} do
      resp =
        conn(:unlock, "/test.txt")
        |> put_req_header("lock-token", "<opaquelocktoken:unknown>")
        |> call(opts)

      assert resp.status == 409
    end
  end

  # --- Unsupported method ---

  describe "what the request says, passed to the backend" do
    setup do
      {:ok, opts: Davy.Plug.init(backend: Davy.Test.RecordingBackend)}
    end

    test "PUT passes the declared body length", %{opts: opts} do
      conn(:put, "/a.txt", "hello") |> put_req_header("content-length", "5") |> call(opts)
      assert_received {:put_content, %{content_length: 5}}

      conn(:put, "/b.txt", "hello")
      |> put_req_header("x-expected-entity-length", "5")
      |> call(opts)

      assert_received {:put_content, %{content_length: 5}}

      conn(:put, "/c.txt", "hello") |> call(opts)
      assert_received {:put_content, %{content_length: nil}}
    end

    test "LOCK on a free path creates a resource of no length", %{opts: opts} do
      lock_body = """
      <?xml version="1.0" encoding="utf-8"?>
      <D:lockinfo xmlns:D="DAV:">
        <D:lockscope><D:exclusive/></D:lockscope>
        <D:locktype><D:write/></D:locktype>
      </D:lockinfo>
      """

      conn(:lock, "/new.txt", lock_body)
      |> put_req_header("content-length", Integer.to_string(byte_size(lock_body)))
      |> call(opts)

      assert_received {:put_content, %{content_length: 0}}
    end

    test "COPY passes the Depth to copy/5", %{opts: opts} do
      conn(:mkcol, "/dir") |> call(opts)

      for {header, depth} <- [{"0", 0}, {"infinity", :infinity}, {nil, :infinity}] do
        request = conn(:copy, "/dir") |> put_req_header("destination", "http://localhost/copy")
        request = if header, do: put_req_header(request, "depth", header), else: request
        call(request, opts)

        assert_received {:copy, %{depth: ^depth}}
      end
    end
  end

  describe "paths no resource can have" do
    test "answers 400 before the backend is asked", %{opts: opts} do
      conn(:put, "/a.txt", "kept") |> call(opts)

      for path <- ["/dir/../a.txt", "/./a.txt", "/dir%2Fa.txt", "/a%00.txt"],
          method <- [:get, :put, :delete, :mkcol, :propfind, :lock] do
        assert conn(method, path, "body") |> call(opts) |> Map.fetch!(:status) == 400
      end

      assert (conn(:get, "/a.txt") |> call(opts)).resp_body == "kept"
    end

    test "COPY and MOVE answer 400 for such a Destination", %{opts: opts} do
      conn(:put, "/a.txt", "kept") |> call(opts)

      for method <- [:copy, :move], destination <- ["/dir/../b.txt", "/dir%2Fb.txt"] do
        resp =
          conn(method, "/a.txt")
          |> put_req_header("destination", "http://localhost" <> destination)
          |> call(opts)

        assert resp.status == 400
      end

      assert (conn(:get, "/a.txt") |> call(opts)).resp_body == "kept"
    end
  end

  describe "unsupported methods" do
    test "returns 405 for POST", %{opts: opts} do
      resp = conn(:post, "/test", "body") |> call(opts)
      assert resp.status == 405
    end
  end

  # --- Helpers ---

  defp get_header(conn, name) do
    case Plug.Conn.get_resp_header(conn, name) do
      [value | _] -> value
      [] -> nil
    end
  end

  defp put_req_header(conn, key, value), do: Plug.Conn.put_req_header(conn, key, value)
  defp as_tenant(conn, tenant), do: put_req_header(conn, "x-tenant", tenant)

  # Text content of every `DAV:` element called `name` in a parsed response.
  defp texts_of({"DAV:", name, _attrs, children} = element, name) do
    [Enum.join(Enum.filter(children, &is_binary/1)) | texts_of_children(element, name)]
  end

  defp texts_of(element, name), do: texts_of_children(element, name)

  defp texts_of_children({_ns, _name, _attrs, children}, name) do
    children
    |> Enum.reject(&is_binary/1)
    |> Enum.flat_map(&texts_of(&1, name))
  end

  defp find_element({"DAV:", name, _attrs, _children} = element, name), do: element

  defp find_element({_ns, _name, _attrs, children}, name) do
    children
    |> Enum.reject(&is_binary/1)
    |> Enum.find_value(&find_element(&1, name))
  end
end
