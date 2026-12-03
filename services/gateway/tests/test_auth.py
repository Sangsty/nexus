from tests.conftest import register_and_login


async def test_register_login_me(ctx):
    c = ctx["client"]
    headers = await register_and_login(c)
    r = await c.get("/v1/auth/me", headers=headers)
    assert r.status_code == 200
    assert r.json()["email"] == "jai@example.com"


async def test_duplicate_email_rejected(ctx):
    c = ctx["client"]
    await register_and_login(c)
    r = await c.post("/v1/auth/register", json={"email": "JAI@example.com", "password": "another-pass"})
    assert r.status_code == 409


async def test_wrong_password_and_unknown_user_look_identical(ctx):
    c = ctx["client"]
    await register_and_login(c)
    wrong = await c.post("/v1/auth/token", data={"username": "jai@example.com", "password": "nope-nope"})
    unknown = await c.post("/v1/auth/token", data={"username": "x@example.com", "password": "nope-nope"})
    assert wrong.status_code == unknown.status_code == 401
    assert wrong.json() == unknown.json()


async def test_protected_route_requires_valid_token(ctx):
    c = ctx["client"]
    assert (await c.get("/v1/auth/me")).status_code == 401
    r = await c.get("/v1/auth/me", headers={"Authorization": "Bearer garbage"})
    assert r.status_code == 401


async def test_short_password_rejected(ctx):
    r = await ctx["client"].post("/v1/auth/register", json={"email": "a@b.com", "password": "short"})
    assert r.status_code == 422
