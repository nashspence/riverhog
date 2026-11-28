"""Cheap mechanism witnesses; these do not establish production-KDF latency."""

import hashlib
import io
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from riverhog_age import CHUNK_SIZE, AgeDecryptError, AgeFormatError
from stream_io import (
    AgeEncryptWriter,
    IteratorReader,
    PublicationUncertain,
    durable_publish,
    iter_decrypt_bounded,
)


class PartialSink(io.BytesIO):
    def write(self, data):
        return super().write(data[:17])


class StreamTests(unittest.TestCase):
    def encrypted(self, plaintext, sink=None):
        sink = io.BytesIO() if sink is None else sink
        writer = AgeEncryptWriter(sink, b"synthetic fixture", log_n=1, allow_test_kdf=True)
        for offset in range(0, len(plaintext), 997):
            writer.write(plaintext[offset : offset + 997])
        writer.finish()
        return sink.getvalue(), writer

    def reader(self, ciphertext):
        return IteratorReader(
            iter_decrypt_bounded(
                io.BytesIO(ciphertext),
                b"synthetic fixture",
                expected_log_n=1,
                allow_test_kdf=True,
                read_size=1031,
            )
        )

    def test_boundaries_and_partial_writes(self):
        for size in (0, 1, CHUNK_SIZE - 1, CHUNK_SIZE, CHUNK_SIZE + 1, CHUNK_SIZE * 2):
            with self.subTest(size=size):
                plaintext = (bytes(range(256)) * ((size + 255) // 256))[:size]
                ciphertext, writer = self.encrypted(plaintext, PartialSink())
                reader = self.reader(ciphertext)
                recovered = bytearray()
                while part := reader.read(991):
                    recovered.extend(part)
                self.assertEqual(recovered, plaintext)
                self.assertTrue(reader.exhausted)
                self.assertEqual(writer.plaintext_bytes, size)
                self.assertEqual(writer.ciphertext_bytes, len(ciphertext))
                self.assertEqual(writer.ciphertext_sha256, hashlib.sha256(ciphertext).hexdigest())
                self.assertLessEqual(writer.max_buffer_bytes, CHUNK_SIZE)
                self.assertEqual(writer.chunks, max(1, (size + CHUNK_SIZE - 1) // CHUNK_SIZE))
                with self.assertRaises(ValueError):
                    writer.finish()
                with self.assertRaises(ValueError):
                    writer.write(b"late")

    def test_final_tag_is_required_even_after_early_plaintext(self):
        ciphertext, _ = self.encrypted(b"x" * (CHUNK_SIZE * 2 + 11))
        reader = self.reader(ciphertext[:-1])
        self.assertEqual(reader.read(1), b"x")
        self.assertFalse(reader.exhausted)
        with self.assertRaises((AgeDecryptError, AgeFormatError)):
            reader.drain()

    def test_header_is_bounded_and_kdf_setting_is_admitted(self):
        with self.assertRaises(AgeFormatError):
            list(iter_decrypt_bounded(io.BytesIO(b"A" * 513), b"fixture"))
        ciphertext, _ = self.encrypted(b"fixture")
        with self.assertRaises(AgeFormatError):
            list(iter_decrypt_bounded(io.BytesIO(ciphertext), b"synthetic fixture"))
        with self.assertRaises(ValueError):
            AgeEncryptWriter(io.BytesIO(), b"fixture", log_n=1)
        with self.assertRaises(ValueError):
            self.reader(ciphertext).read()

    def test_tamper_and_wrong_passphrase_fail(self):
        ciphertext, _ = self.encrypted(b"sensitive synthetic bytes")
        tampered = ciphertext[:-1] + bytes((ciphertext[-1] ^ 1,))
        with self.assertRaises(AgeDecryptError):
            self.reader(tampered).drain()
        with self.assertRaises(AgeDecryptError):
            list(
                iter_decrypt_bounded(
                    io.BytesIO(ciphertext),
                    b"wrong synthetic fixture",
                    expected_log_n=1,
                    allow_test_kdf=True,
                )
            )

    def test_sink_failure_cannot_be_retried_as_continuation(self):
        class FailingSink(io.BytesIO):
            def write(self, data):
                if self.tell() >= 200:
                    return 0
                return super().write(data[: min(len(data), 200 - self.tell())])

        writer = AgeEncryptWriter(FailingSink(), b"fixture", log_n=1, allow_test_kdf=True)
        with self.assertRaises(OSError):
            writer.write(b"x" * (CHUNK_SIZE + 1))
        with self.assertRaises(ValueError):
            writer.finish()

    def test_no_replace_publication_and_exact_receiving(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            staged, final = root / "staged", root / "final"
            staged.write_bytes(b"sealed encrypted fixture")
            counts = durable_publish(staged, final)
            self.assertEqual(
                counts, {"file_fsync": 1, "directory_fsync": 1, "links": 1, "unlinks": 1}
            )
            self.assertFalse(staged.exists())
            staged.write_bytes(b"another unpublished fixture")
            with self.assertRaises(FileExistsError):
                durable_publish(staged, final)
            self.assertEqual(final.read_bytes(), b"sealed encrypted fixture")

    def test_post_link_failure_is_uncertain_and_preserves_final(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            staged, final = root / "staged", root / "final"
            staged.write_bytes(b"sealed encrypted fixture")
            with patch("stream_io.fsync_directory", side_effect=OSError("injected")):
                with self.assertRaises(PublicationUncertain):
                    durable_publish(staged, final)
            self.assertEqual(final.read_bytes(), b"sealed encrypted fixture")

    def test_ambiguous_link_error_is_not_reported_as_absent(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            staged, final = root / "staged", root / "final"
            staged.write_bytes(b"sealed encrypted fixture")
            real_link = os.link

            def effect_then_error(*args, **kwargs):
                real_link(*args, **kwargs)
                raise OSError("injected response loss")

            with patch("stream_io.os.link", side_effect=effect_then_error):
                with self.assertRaises(PublicationUncertain):
                    durable_publish(staged, final)
            self.assertEqual(final.read_bytes(), b"sealed encrypted fixture")
            self.assertTrue(staged.exists())


if __name__ == "__main__":
    unittest.main()
