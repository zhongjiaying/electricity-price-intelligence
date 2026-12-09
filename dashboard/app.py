"""Read-only serving API. No browser receives Atlas credentials."""
from pathlib import Path
from flask import Flask, jsonify, send_from_directory
from .data import configured_cache


def create_app(cache=None):
    app=Flask(__name__,static_folder='static',static_url_path='/assets')
    app.config.update(MAX_CONTENT_LENGTH=1024,JSON_SORT_KEYS=False)
    holder={'cache':cache}

    @app.after_request
    def headers(response):
        response.headers['X-Content-Type-Options']='nosniff'
        response.headers['X-Frame-Options']='SAMEORIGIN'
        response.headers['Referrer-Policy']='no-referrer'
        response.headers['Content-Security-Policy']="default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'self'"
        if response.mimetype=='application/json':response.headers['Cache-Control']='no-store'
        return response

    @app.get('/')
    def index():
        return send_from_directory(Path(__file__).parent/'static','index.html')

    @app.get('/healthz')
    def health():
        return jsonify(status='ok')

    @app.get('/api/snapshot')
    def snapshot():
        try:
            if holder['cache'] is None:holder['cache']=configured_cache()
            return jsonify(holder['cache'].get())
        except Exception as exc:
            print('DASHBOARD_UNAVAILABLE '+type(exc).__name__,flush=True)
            return jsonify(error='Live data is temporarily unavailable. Please retry shortly.'),503

    return app
