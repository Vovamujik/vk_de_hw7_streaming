import json
import unittest

from jsonschema import ValidationError

from stream.broker import encode
from stream.data import now, select
from stream.model import chunks, merge, supported_format
from stream.verify import check_ids


class PipelineTest(unittest.TestCase):
    def test_sort_before_dedup(self):
        rows = [
            dict(published_at=d, vacancy_id=i, description=s)
            for d, i, s in [
                ("2024-09-11", 10, "A"),
                ("2024-09-12", 1, "B"),
                ("2024-09-12", 2, "A"),
                ("2024-09-12", 3, "B"),
                ("2024-09-11", 11, "A "),
            ]
        ]
        self.assertEqual([r["vacancy_id"] for r in select(rows)], [3, 2, 11])

    def test_chunks_preserve_tail_and_overlap(self):
        for text in ["я" * 6402, "слово " * 702 + "гибрид", "короткое"]:
            parts = list(chunks(text))
            self.assertTrue(all(0 < len(s) <= 2200 for s in parts))
            self.assertEqual(parts[0] + "".join(s[200:] for s in parts[1:]), text)
        self.assertEqual(merge(["не указано", "удалённо", "гибрид", "офис"]), "гибрид")

    def test_missing_format(self):
        self.assertEqual(supported_format("Go", "Гибкий график, ДМС", "удалённо"), "не указано")
        self.assertEqual(supported_format("Remote Go", "Гибкий график", "удалённо"), "удалённо")

    def test_schema(self):
        answer = dict(vacancy_id=1, grade="lead", work_format="гибрид", model="model", answered_at=now())
        self.assertEqual(json.loads(encode("answers", answer)), answer)
        for changes in (
            {"grade": "unknown"},
            {"vacancy_id": "1"},
            {"work_format": "remote"},
            {"unexpected": True},
            {"answered_at": "вчера"},
        ):
            with self.assertRaises(ValidationError):
                encode("answers", answer | changes)
        with self.assertRaises(ValidationError):
            encode("vacancies", {"vacancy_id": 1, "name": "Go", "sent_at": now()})

    def test_same_size_can_hide_duplicate_or_unexpected_id(self):
        for ids in ([1, 1], [1, 3]):
            with self.assertRaises(ValueError):
                check_ids("test", [{"vacancy_id": k} for k in ids], {1, 2})


if __name__ == "__main__":
    unittest.main()
