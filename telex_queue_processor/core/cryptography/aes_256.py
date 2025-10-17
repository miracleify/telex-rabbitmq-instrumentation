from cryptography.hazmat.primitives.ciphers.aead import AESGCM
import json
import os

class CredentialCrypto:
    def __init__(self, encryption_key_hex: str):
        """
        Initialize with hex-encoded 32-byte key
        
        Args:
            encryption_key_hex: 64-character hex string
        """
        self.key = encryption_key_hex.encode()
        if len(self.key) != 32:
            raise ValueError(f"Key must be 32 bytes, got {len(self.key)}")
        
        self.aesgcm = AESGCM(self.key)
        self.nonce_size = 12  # Standard for GCM
    
    def encrypt(self, data: dict) -> bytes:
        """Encrypt dictionary to bytes"""
        json_bytes = json.dumps(data).encode('utf-8')
        nonce = os.urandom(self.nonce_size)
        ciphertext = self.aesgcm.encrypt(nonce, json_bytes, None)
        return nonce + ciphertext
    
    def decrypt(self, ciphertext: bytes) -> dict:
        """Decrypt bytes to dictionary"""
        nonce = ciphertext[:self.nonce_size]
        encrypted_data = ciphertext[self.nonce_size:]
        decrypted_bytes = self.aesgcm.decrypt(nonce, encrypted_data, None)
        return json.loads(decrypted_bytes.decode('utf-8'))
