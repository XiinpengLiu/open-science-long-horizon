import json, urllib.request, urllib.error
from pathlib import Path
from campaign.contracts import CampaignSpec
from campaign.store import CampaignStore
from campaign.server import make_server, serve_in_thread

def test_server_auth_and_list(tmp_path):
    s = CampaignStore(tmp_path / "c.sqlite"); s.init_db()
    s.create_campaign(CampaignSpec.from_yaml(Path(__file__).parents[2] / "examples" / "tessera.yaml"), campaign_id="s1")
    srv = make_server(s, "tok"); serve_in_thread(srv); base = f"http://127.0.0.1:{srv.server_port}"
    op = urllib.request.build_opener(urllib.request.ProxyHandler({}))  # a system proxy must not see loopback calls
    try:
        op.open(base + "/campaigns"); assert False
    except urllib.error.HTTPError as e:
        assert e.code == 401
    req = urllib.request.Request(base + "/campaigns", headers={"Authorization": "Bearer tok"})
    assert json.load(op.open(req))["campaigns"][0]["id"] == "s1"
    srv.shutdown()
