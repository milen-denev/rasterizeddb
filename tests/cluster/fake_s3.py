"""A minimal S3 for the cluster tests, on a thread of the test itself."""


def start_fake_s3(port):
    """A minimal S3 on a thread of this process, as core's fake_s3.rs: path
    style, whole-object PUT/GET (ranges), ListObjectsV2, batch delete and
    multipart. Signatures are not checked."""
    import http.server, re, threading, time, urllib.parse
    objects, uploads, lock = {}, {}, threading.Lock()
    esc = lambda t: t.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    unesc = lambda t: t.replace("&lt;", "<").replace("&gt;", ">").replace("&amp;", "&")

    class H(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *a):
            pass

        def reply(self, code, body=b"", headers=()):
            body = body.encode() if isinstance(body, str) else body
            self.send_response(code)
            for k, v in headers:
                self.send_header(k, v)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        def handle_any(self):
            n = int(self.headers.get("Content-Length") or 0)
            body = self.rfile.read(n) if n else b""
            path, _, q = self.path.partition("?")
            query = dict(urllib.parse.parse_qsl(q, keep_blank_values=True))
            path = urllib.parse.unquote(path.lstrip("/"))
            bucket, _, key = path.partition("/")
            full, m = f"{bucket}/{key}", self.command
            with lock:
                if m == "GET" and not key and "uploads" in query:
                    xml = "".join(f"<Upload><Key>{esc(o.split('/', 1)[1])}</Key><UploadId>{i}</UploadId></Upload>"
                                  for i, (o, _) in uploads.items() if o.startswith(bucket + "/"))
                    return self.reply(200, f"<ListMultipartUploadsResult>{xml}</ListMultipartUploadsResult>")
                if m == "GET" and not key:
                    prefix, after = query.get("prefix", ""), query.get("continuation-token")
                    names = sorted(k[len(bucket) + 1:] for k in objects if k.startswith(f"{bucket}/{prefix}"))
                    if after:
                        names = [x for x in names if x > after]
                    page, more = names[:1000], len(names) > 1000
                    xml = "".join(f"<Contents><Key>{esc(x)}</Key><Size>{len(objects[bucket + '/' + x])}</Size></Contents>" for x in page)
                    xml += f"<IsTruncated>{'true' if more else 'false'}</IsTruncated>"
                    if more:
                        xml += f"<NextContinuationToken>{esc(page[-1])}</NextContinuationToken>"
                    return self.reply(200, f"<ListBucketResult>{xml}</ListBucketResult>")
                if m == "POST" and not key and "delete" in query:
                    for k in re.findall(r"<Key>(.*?)</Key>", body.decode()):
                        objects.pop(f"{bucket}/{unesc(k)}", None)
                    return self.reply(200, "<DeleteResult></DeleteResult>")
                if m == "POST" and "uploads" in query:
                    uid = f"upload{len(uploads) + 1}-{time.time_ns()}"
                    uploads[uid] = (full, {})
                    return self.reply(200, f"<InitiateMultipartUploadResult><UploadId>{uid}</UploadId></InitiateMultipartUploadResult>")
                if m == "PUT" and "uploadId" in query:
                    up = uploads.get(query["uploadId"])
                    if up is None:
                        return self.reply(404, "<Error><Code>NoSuchUpload</Code></Error>")
                    num = int(query.get("partNumber", "0"))
                    up[1][num] = body
                    return self.reply(200, b"", [("ETag", f'"part{num}"')])
                if m == "POST" and "uploadId" in query:
                    up = uploads.pop(query["uploadId"], None)
                    if up is None:
                        return self.reply(404, "<Error><Code>NoSuchUpload</Code></Error>")
                    objects[up[0]] = b"".join(up[1][int(x)] for x in re.findall(r"<PartNumber>(\d+)</PartNumber>", body.decode()))
                    return self.reply(200, "<CompleteMultipartUploadResult></CompleteMultipartUploadResult>")
                if m == "DELETE" and "uploadId" in query:
                    return self.reply(204 if uploads.pop(query["uploadId"], None) else 404)
                if m == "PUT":
                    objects[full] = body
                    return self.reply(200, b"", [("ETag", '"fake"')])
                if m in ("GET", "HEAD"):
                    if full not in objects:
                        return self.reply(404, f"<Error><Code>NoSuchKey</Code><Key>{esc(key)}</Key></Error>")
                    data, rng = objects[full], self.headers.get("Range")
                    if rng and rng.startswith("bytes="):
                        a, _, b = rng[6:].partition("-")
                        start = int(a or 0)
                        if start >= len(data):
                            return self.reply(416)
                        end = min(int(b) + 1, len(data)) if b else len(data)
                        return self.reply(206, data[start:end])
                    return self.reply(200, data)
                if m == "DELETE":
                    objects.pop(full, None)
                    return self.reply(204)
            return self.reply(400, f"<Error><Code>Unsupported</Code><Message>{m} {self.path}</Message></Error>")

        do_GET = do_PUT = do_POST = do_DELETE = do_HEAD = handle_any

    server = http.server.ThreadingHTTPServer(("127.0.0.1", port), H)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return objects
