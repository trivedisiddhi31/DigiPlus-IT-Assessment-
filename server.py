#!/usr/bin/env python3
"""Console + API on http://localhost:8000. Every JSON reply carries handover_ref."""
import json, os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
HERE = os.path.dirname(os.path.abspath(__file__))
DATA = json.load(open(os.path.join(HERE, 'out.json')))

class H(BaseHTTPRequestHandler):
    def send(self, code, body, kind):
        self.send_response(code)
        self.send_header('Content-Type', kind + '; charset=utf-8')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def reply(self, code, doc):
        self.send(code, json.dumps({'handover_ref': 'NOC-5980', **doc}).encode(), 'application/json')
    def do_GET(self):
        p = self.path.split('?')[0]
        if p == '/':
            self.send(200, open(os.path.join(HERE, 'index.html'), 'rb').read(), 'text/html')
        elif p.startswith('/api/') and p[5:] in DATA:
            self.reply(200, {p[5:]: DATA[p[5:]]})
        else:
            self.reply(404, {'error': 'not found'})
    def send_error(self, code, message=None, explain=None):  # keep errors JSON too
        self.reply(code, {'error': message or 'error'})

ThreadingHTTPServer(('127.0.0.1', 8000), H).serve_forever()
