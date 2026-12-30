FROM alpine:3.20
RUN apk add --no-cache py3-pyftpdlib \
    && mkdir -p /data/upload /app \
    && printf '%s\n' \
       'from pyftpdlib.authorizers import DummyAuthorizer' \
       'from pyftpdlib.handlers import FTPHandler' \
       'from pyftpdlib.servers import FTPServer' \
       'authorizer = DummyAuthorizer()' \
       'authorizer.add_user("rdx", "rdxpass", "/data", perm="elradfmwMT")' \
       'handler = FTPHandler' \
       'handler.authorizer = authorizer' \
       'handler.masquerade_address = "127.0.0.1"' \
       'handler.passive_ports = range(21100, 21111)' \
       'FTPServer(("0.0.0.0", 21), handler).serve_forever()' \
       > /app/server.py
EXPOSE 21 21100-21110
CMD ["python3", "/app/server.py"]
