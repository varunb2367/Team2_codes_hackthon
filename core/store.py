"""Tiny storage layer: local folder for the demo, Azure Blob in the cloud."""
import json, os, pathlib, re

NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,62}$")

def safe(*names):
    for n in names:
        if not isinstance(n, str) or not NAME.match(n):
            raise ValueError(f"invalid name: {n!r}")

class Store:
    def read_json(self, path, default=None):
        text = self.read(path)
        return default if text is None else json.loads(text)

    def write_json(self, path, obj):
        self.write(path, json.dumps(obj, indent=2))

class LocalStore(Store):
    def __init__(self, root):
        self.root = pathlib.Path(root)

    def read(self, path):
        p = self.root / path
        return p.read_text(encoding="utf-8-sig") if p.is_file() else None

    def write(self, path, text):
        p = self.root / path
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(text, encoding="utf-8")

    def list(self, prefix):
        base = self.root / prefix
        return sorted(p.relative_to(self.root).as_posix() for p in base.rglob("*") if p.is_file())

class BlobStore(Store):
    def __init__(self, conn, container="configguard"):
        from azure.storage.blob import BlobServiceClient
        from azure.core.exceptions import ResourceExistsError
        self.c = BlobServiceClient.from_connection_string(conn).get_container_client(container)
        try:
            self.c.create_container()
        except ResourceExistsError:
            pass

    def read(self, path):
        from azure.core.exceptions import ResourceNotFoundError
        try:
            return self.c.download_blob(path).readall().decode("utf-8-sig")
        except ResourceNotFoundError:
            return None

    def write(self, path, text):
        self.c.upload_blob(path, text.encode("utf-8"), overwrite=True)

    def list(self, prefix):
        return sorted(b.name for b in self.c.list_blobs(name_starts_with=prefix.rstrip("/") + "/"))

def default_store():
    conn = os.getenv("DATA_CONNECTION") or os.getenv("AzureWebJobsStorage")
    return BlobStore(conn) if conn else LocalStore(os.getenv("DATA_DIR", ".data"))
