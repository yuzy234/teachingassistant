"""
企业微信消息加解密
基于官方 WXBizMsgCrypt 协议，适配 Python 3 + pycryptodome
"""

import base64
import hashlib
import socket
import struct
import time
import xml.etree.ElementTree as ET
from Crypto.Cipher import AES
import logging

logger = logging.getLogger(__name__)


class WXBizMsgCrypt:
    """企业微信消息加解密"""

    def __init__(self, token: str, encoding_aes_key: str, corp_id: str):
        self.token = token
        self.corp_id = corp_id
        self.aes_key = base64.b64decode(encoding_aes_key + "=")

    def _signature(self, timestamp: str, nonce: str, encrypt: str) -> str:
        items = sorted([self.token, timestamp, nonce, encrypt])
        return hashlib.sha1("".join(items).encode("utf-8")).hexdigest()

    def _pad(self, text: bytes) -> bytes:
        pad_len = 32 - (len(text) % 32)
        return text + bytes([pad_len] * pad_len)

    def _unpad(self, text: bytes) -> bytes:
        pad_len = text[-1]
        return text[:-pad_len]

    def verify_url(self, msg_signature: str, timestamp: str, nonce: str, echostr: str) -> str:
        sign = self._signature(timestamp, nonce, echostr)
        if sign != msg_signature:
            raise ValueError("Signature verification failed")

        aes_msg = base64.b64decode(echostr)
        cryptor = AES.new(self.aes_key, AES.MODE_CBC, self.aes_key[:16])
        plain = self._unpad(cryptor.decrypt(aes_msg))

        msg_len = struct.unpack("!I", plain[16:20])[0]
        msg = plain[20 : 20 + msg_len].decode("utf-8")
        return msg

    def decrypt_msg(self, post_data: str, msg_signature: str, timestamp: str, nonce: str) -> str:
        tree = ET.fromstring(post_data)
        encrypt = tree.find("Encrypt").text

        sign = self._signature(timestamp, nonce, encrypt)
        if sign != msg_signature:
            raise ValueError("Signature verification failed")

        aes_msg = base64.b64decode(encrypt)
        cryptor = AES.new(self.aes_key, AES.MODE_CBC, self.aes_key[:16])
        plain = self._unpad(cryptor.decrypt(aes_msg))

        msg_len = struct.unpack("!I", plain[16:20])[0]
        msg = plain[20 : 20 + msg_len].decode("utf-8")
        from_corp_id = plain[20 + msg_len :].decode("utf-8")

        if from_corp_id != self.corp_id:
            raise ValueError(f"Corp ID mismatch: {from_corp_id} != {self.corp_id}")

        return msg

    def encrypt_msg(self, reply_msg: str, nonce: str, timestamp: str = None) -> str:
        if timestamp is None:
            timestamp = str(int(time.time()))

        rand_bytes = socket.inet_aton("1.2.3.4") * 4
        msg_bytes = reply_msg.encode("utf-8")
        corp_bytes = self.corp_id.encode("utf-8")
        plain = rand_bytes + struct.pack("!I", len(msg_bytes)) + msg_bytes + corp_bytes
        plain = self._pad(plain)

        cryptor = AES.new(self.aes_key, AES.MODE_CBC, self.aes_key[:16])
        encrypted = base64.b64encode(cryptor.encrypt(plain)).decode("utf-8")
        sign = self._signature(timestamp, nonce, encrypted)

        return f"""<xml>
<Encrypt><![CDATA[{encrypted}]]></Encrypt>
<MsgSignature><![CDATA[{sign}]]></MsgSignature>
<TimeStamp>{timestamp}</TimeStamp>
<Nonce><![CDATA[{nonce}]]></Nonce>
</xml>"""
