import base64
from Crypto.Cipher import ChaCha20_Poly1305
from telex_queue_processor.config.logger import logger
from typing import Optional


def decrypt_api_key(api_key: str, encryption_key: str) -> tuple[Optional[str], Optional[str]]:
    """
    Decrypts an API key using XChaCha20-Poly1305.

    Args:
        api_key: The encrypted API key, prefixed with 'tlx-'.
        encryption_key: A 32-byte base key as a UTF-8 string.

    Returns:
        A tuple of two strings:\n
        - Last 12 characters of the org_id (UUID)
        - Last 12 characters of the agent_id (UUID)
    """
    if not (api_key) or not (encryption_key):
        return None, None

    if not api_key.startswith("tlx-"):
        logger.error(f"Invalid API key supplied: {api_key}")
        return None, None

    encoded = api_key[4:] + "=="
    encoded = encoded.replace("-", "+")

    try:
        decoded = base64.b64decode(encoded)
    except Exception:
        logger.error(f"Invalid base64 encoding of key: {api_key}")
        return None, None

    nonce = decoded[:24]
    ciphertext = decoded[24:-16]
    tag = decoded[-16:]

    encoded_encryption_key = encryption_key.encode("utf-8")

    try:
        cipher = ChaCha20_Poly1305.new(key=encoded_encryption_key, nonce=nonce)
        plaintext = cipher.decrypt_and_verify(ciphertext, tag)

        plaintext_str = plaintext.decode("utf-8")
        return plaintext_str[:12], plaintext_str[12:]
    except Exception:
        logger.error(f"Decryption failed or invalid key: {api_key}")
        return None, None


if __name__ == '__main__':
    a, b = decrypt_api_key("something", "another thing")
    print(a, b)
