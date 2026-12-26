"""Use HTTPS for the upstream Eporner extractor's legacy JSON endpoint."""

from yt_dlp.extractor.eporner import EpornerIE as _BuiltinEpornerIE


class _EpornerHttpsIE(_BuiltinEpornerIE, plugin_name="utd_https"):
    def _download_json(self, url_or_request, *args, **kwargs):
        # Preserve the endpoint, parameters, headers, and all access checks.
        prefix = "http://www.eporner.com/xhr/video/"
        if isinstance(url_or_request, str) and url_or_request.startswith(prefix):
            url_or_request = "https://" + url_or_request[len("http://"):]
        return super()._download_json(url_or_request, *args, **kwargs)
