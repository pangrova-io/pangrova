"""Test-only verification of SDK-generated OSS V4 signed requests.

Algorithm: Alibaba Cloud OSS developer reference, V4 signatures in presigned URLs.
The test secret is synthetic; never used by product or returned as a URL.
"""

import hashlib
import hmac
import urllib.parse


def verify(headers, path, bucket, object_key, version, token="fixture-sts", method="GET"):
    url = urllib.parse.urlsplit(path)
    pairs = urllib.parse.parse_qsl(url.query, keep_blank_values=True)
    query = dict(pairs)
    assert len(query) == len(pairs)
    if version is None:
        assert method == "PUT" and "versionId" not in query
    else:
        assert query["versionId"] == version
    assert query["x-oss-security-token"] == token
    assert query["x-oss-signature-version"] == "OSS4-HMAC-SHA256"
    date = query["x-oss-date"]
    scope = f"{date[:8]}/cn-hangzhou/oss/aliyun_v4_request"
    assert query["x-oss-credential"] == "fixture-access/" + scope
    assert 1 <= int(query["x-oss-expires"]) <= 60
    expected = query.pop("x-oss-signature")

    def quote(value):
        return urllib.parse.quote(value, safe="-_.~")

    canonical_query = "&".join(
        f"{key}={value}" if value else key
        for key, value in sorted((quote(k), quote(v)) for k, v in query.items())
    )
    additional = query.get("x-oss-additional-headers", "")
    names = {name.lower() for name in headers.keys()}
    mandatory = {
        name
        for name in names
        if name.startswith("x-oss-") or name in ("content-type", "content-md5")
    }
    signed = mandatory.union(additional.split(";") if additional else ())
    canonical_headers = "".join(
        f"{name}:{headers[name].strip()}\n" for name in sorted(signed)
    )
    canonical_uri = urllib.parse.quote(f"/{bucket}/{object_key}", safe="/-_.~")
    assert method in ("GET", "HEAD", "PUT")
    canonical = "\n".join(
        [
            method,
            canonical_uri,
            canonical_query,
            canonical_headers,
            additional,
            "UNSIGNED-PAYLOAD",
        ]
    )
    signed_data = "\n".join(
        [
            "OSS4-HMAC-SHA256",
            date,
            scope,
            hashlib.sha256(canonical.encode()).hexdigest(),
        ]
    ).encode()
    key = b"aliyun_v4fixture-secret"
    for field in (date[:8], "cn-hangzhou", "oss", "aliyun_v4_request"):
        key = hmac.digest(key, field.encode(), "sha256")
    assert hmac.compare_digest(
        expected, hmac.new(key, signed_data, "sha256").hexdigest()
    )
    if method == "GET":
        assert headers["x-oss-range-behavior"] == "standard"
    else:
        assert headers["Range"] is None
        assert headers["x-oss-range-behavior"] is None
    assert headers["Accept-Encoding"] == "identity"
