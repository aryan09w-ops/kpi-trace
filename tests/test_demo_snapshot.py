from streamlit.testing.v1 import AppTest

from pipeline.config import ROOT


def test_dashboard_falls_back_to_the_snapshot(monkeypatch, tmp_path):
    monkeypatch.setattr("pipeline.config.SERVE", tmp_path)
    app = AppTest.from_file(str(ROOT / "app" / "dashboard.py"), default_timeout=60).run()
    assert not app.exception
    assert "snapshot" in app.caption[0].value
    app.selectbox[1].select("Meta").run()
    assert not app.exception
