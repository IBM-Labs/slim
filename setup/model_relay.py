#!/usr/bin/env python3
"""A local relay for the agent's model: listens on 127.0.0.1:PORT and forwards every request to an Anthropic-compatible
endpoint, streaming the response back. The pipeline passes the agent only ANTHROPIC_BASE_URL and ANTHROPIC_AUTH_TOKEN (a
bearer token), as in the runs, where a relay on the same address forwarded to the model gateway. With an Anthropic API key
(x-api-key), the relay makes that work: the agent's bearer token is checked against a local token, and the request goes
upstream with the key. Reads UPSTREAM (default https://api.anthropic.com), ANTHROPIC_API_KEY or UPSTREAM_AUTH_TOKEN, and
LOCAL_TOKEN from the environment; keys are never logged or written.
usage: model_relay.py [PORT]        (default 18766; setup/model-env.sh starts it)"""
import http.client, http.server, os, sys, urllib.parse

PORT = int(sys.argv[1]) if len(sys.argv) > 1 else 18766
UP = urllib.parse.urlsplit(os.environ.get('UPSTREAM', 'https://api.anthropic.com'))
API_KEY, UP_TOKEN, LOCAL = os.environ.get('ANTHROPIC_API_KEY'), os.environ.get('UPSTREAM_AUTH_TOKEN'), os.environ['LOCAL_TOKEN']
HOP = {'connection', 'keep-alive', 'proxy-authenticate', 'proxy-authorization', 'te', 'trailers', 'transfer-encoding', 'upgrade',
       'host', 'content-length', 'authorization', 'x-api-key'}


class Relay(http.server.BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def log_message(self, fmt, *args):   # one line per request, no headers
        sys.stderr.write('%s %s\n' % (self.log_date_time_string(), fmt % args))

    def relay(self):
        auth = self.headers.get('Authorization', '')
        if auth != f'Bearer {LOCAL}' and self.headers.get('x-api-key') != LOCAL:
            self.send_error(401, 'bad local token'); return
        body = self.rfile.read(int(self.headers.get('Content-Length') or 0))
        hdrs = {k: v for k, v in self.headers.items() if k.lower() not in HOP}
        if API_KEY:
            hdrs['x-api-key'] = API_KEY
        else:
            hdrs['Authorization'] = f'Bearer {UP_TOKEN}'
        conn = (http.client.HTTPSConnection if UP.scheme == 'https' else http.client.HTTPConnection)(UP.netloc, timeout=600)
        path = (UP.path.rstrip('/') + self.path) if UP.path not in ('', '/') else self.path
        try:
            conn.request(self.command, path, body=body or None, headers=hdrs)
            r = conn.getresponse()
            self.send_response(r.status, r.reason)
            for k, v in r.getheaders():
                if k.lower() not in HOP:
                    self.send_header(k, v)
            self.send_header('Transfer-Encoding', 'chunked'); self.end_headers()
            while True:   # streamed (server-sent events) responses pass through as they arrive
                chunk = r.read1(65536) if hasattr(r, 'read1') else r.read(65536)
                if not chunk:
                    break
                self.wfile.write(b'%x\r\n%s\r\n' % (len(chunk), chunk)); self.wfile.flush()
            self.wfile.write(b'0\r\n\r\n')
        finally:
            conn.close()

    do_GET = do_POST = do_PUT = do_DELETE = do_HEAD = relay


if __name__ == '__main__':
    if not (API_KEY or UP_TOKEN):
        sys.exit('set ANTHROPIC_API_KEY (x-api-key endpoints) or UPSTREAM_AUTH_TOKEN (bearer endpoints)')
    http.server.ThreadingHTTPServer(('127.0.0.1', PORT), Relay).serve_forever()
