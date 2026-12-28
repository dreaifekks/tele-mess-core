from __future__ import annotations

from importlib import resources


def console_html() -> str:
    pkg = resources.files("tele_mess_core.server")
    html = pkg.joinpath("console.html").read_text(encoding="utf-8")
    preview_js = pkg.joinpath("console_preview.js").read_text(encoding="utf-8")
    app_js = pkg.joinpath("console_app.js").read_text(encoding="utf-8")
    return html.replace("/*__CONSOLE_PREVIEW_JS__*/", preview_js).replace("/*__CONSOLE_APP_JS__*/", app_js)
