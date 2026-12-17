{
  "targets": [{
    "target_name": "tammarpg",
    "sources": ["sha256.c"],
    "defines": ["NAPI_VERSION=8"],
    "conditions": [
      ["OS == 'linux'", { "ldflags": ["-Wl,-z,now"] }]
    ]
  }]
}
