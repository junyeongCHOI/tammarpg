#include <node_api.h>
#include <stdint.h>
#include <string.h>

#ifdef __APPLE__
#include <CommonCrypto/CommonDigest.h>
#define digest(data, size, out) CC_SHA256(data, size, out)
#else
#include <openssl/evp.h>
#define digest(data, size, out) EVP_Digest(data, size, out, NULL, sha256, NULL)
#endif

static int bytes(napi_env env, napi_value value, uint8_t **data, size_t *length) {
  napi_typedarray_type type;
  void *ptr;
  if (napi_get_typedarray_info(env, value, &type, length, &ptr, NULL, NULL) != napi_ok ||
      type != napi_uint8_array || !ptr) return 0;
  *data = ptr;
  return 1;
}

// Input and output omit the 20-byte PostgreSQL array header.
static napi_value hash_batch(napi_env env, napi_callback_info info) {
  size_t argc = 2, left, space;
  napi_value args[2], result = NULL;
  uint8_t *src, *dst;
#ifndef __APPLE__
  EVP_MD *sha256 = NULL;
#endif
  if (napi_get_cb_info(env, info, &argc, args, NULL, NULL) != napi_ok ||
      argc != 2 || !bytes(env, args[0], &src, &left) || !bytes(env, args[1], &dst, &space) ||
      !space || space > 36000 || space % 36) goto invalid;
  if ((uintptr_t)src < (uintptr_t)dst + space && (uintptr_t)dst < (uintptr_t)src + left) goto invalid;
#ifndef __APPLE__
  // Fetch the provider once per batch, using the process's OpenSSL settings.
  sha256 = EVP_MD_fetch(NULL, "SHA256", NULL);
  if (!sha256) goto failed;
#endif
  while (space) {
    if (left < 4) goto invalid;
    uint32_t size = (uint32_t)src[0] << 24 | (uint32_t)src[1] << 16 | src[2] << 8 | src[3];
    if (size > left - 4) goto invalid;
    memcpy(dst, "\0\0\0\x20", 4);
    if (!digest(src + 4, size, dst + 4)) goto failed;
    src += 4 + (size_t)size;
    left -= 4 + (size_t)size;
    dst += 36;
    space -= 36;
  }
  if (left) goto invalid;
  result = args[1];
  goto done;
invalid:
  napi_throw_range_error(env, NULL, "Invalid bytea[] digest buffers");
  goto done;
failed:
  napi_throw_error(env, NULL, "SHA-256 failed");
done:
#ifndef __APPLE__
  EVP_MD_free(sha256);
#endif
  return result;
}

NAPI_MODULE_INIT() {
  napi_value fn;
  if (napi_create_function(env, "hashBatch", NAPI_AUTO_LENGTH, hash_batch, NULL, &fn) != napi_ok)
    return NULL;
  return fn;
}
