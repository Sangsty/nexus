from tests.conftest import PDF_BYTES, register_and_login, upload_pdf


async def test_upload_stores_object_and_metadata(ctx):
    c, store = ctx["client"], ctx["store"]
    headers = await register_and_login(c)
    doc = await upload_pdf(c, headers)
    assert doc["size_bytes"] == len(PDF_BYTES)
    assert len(store.objects) == 1
    key = next(iter(store.objects))
    assert key.endswith(f"{doc['id']}/original")


async def test_same_bytes_deduplicated(ctx):
    c, store = ctx["client"], ctx["store"]
    headers = await register_and_login(c)
    first = await upload_pdf(c, headers)
    r = await c.post(
        "/v1/documents", headers=headers, files={"file": ("copy.pdf", PDF_BYTES, "application/pdf")}
    )
    assert r.status_code == 200
    assert r.json()["id"] == first["id"]
    assert len(store.objects) == 1


async def test_fake_pdf_rejected(ctx):
    c = ctx["client"]
    headers = await register_and_login(c)
    r = await c.post(
        "/v1/documents", headers=headers, files={"file": ("evil.pdf", b"MZ\x90\x00", "application/pdf")}
    )
    assert r.status_code == 422


async def test_unsupported_type_rejected(ctx):
    c = ctx["client"]
    headers = await register_and_login(c)
    r = await c.post(
        "/v1/documents", headers=headers, files={"file": ("x.exe", b"MZ", "application/octet-stream")}
    )
    assert r.status_code == 415


async def test_users_cannot_see_each_others_documents(ctx):
    c = ctx["client"]
    alice = await register_and_login(c, "alice@example.com")
    bob = await register_and_login(c, "bob@example.com")
    doc = await upload_pdf(c, alice)
    assert (await c.get(f"/v1/documents/{doc['id']}", headers=bob)).status_code == 404
    assert (await c.get("/v1/documents", headers=bob)).json()["items"] == []
    assert len((await c.get("/v1/documents", headers=alice)).json()["items"]) == 1
