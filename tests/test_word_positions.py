import unittest
from itertools import product

from asr_transcript import _matches


def locate(text, *tokens):
    return _matches(text, [{"text": t} for t in tokens])


def reference(text, words):
    """Enumerate all placements independently, including skipped words."""

    def walk(i, offset):
        if i == len(words):
            yield ()
            return
        for tail in walk(i + 1, offset):
            yield (None,) + tail
        for start in range(offset, len(text)):
            if text.startswith(words[i], start):
                end = start + len(words[i])
                for tail in walk(i + 1, end):
                    yield ((start, end),) + tail

    layouts = list(walk(0, 0))
    scores = [sum(s is not None for s in row) for row in layouts]
    best = max(scores)
    options = [row for row, score in zip(layouts, scores) if score == best]
    return [col[0] if len(set(col)) == 1 else None for col in zip(*options)]


class Positions(unittest.TestCase):
    def test_missing_and_conflicting(self):
        self.assertEqual(locate("前，三，后", "前", "3", "后"), [(0, 1), None, (4, 5)])
        self.assertEqual(locate("aab", "a", "x", "b"), [None, None, (2, 3)])
        self.assertEqual(locate("abc", "a", "a", "c"), [None, None, (2, 3)])
        self.assertEqual(locate("abcd", "ab", "bc", "d"), [None, None, (3, 4)])
        self.assertEqual(locate("甲🚲乙", "甲", "未知", "乙"), [(0, 1), None, (2, 3)])

    def test_separator_and_repeated_token(self):
        self.assertEqual(locate("AB，A.B", "AB", "AB"), [(0, 2), None])
        self.assertEqual(locate("A B，AB", "AB", "AB"), [None, (4, 6)])
        self.assertEqual(
            locate("北 京和南 京", "北京", "和", "南京"), [None, (3, 4), None]
        )

    def test_short_strings_against_exhaustive_search(self):
        for n in range(5):
            for letters in product("ab", repeat=n):
                text = "".join(letters)
                for words in product(("a", "b", "ab", "aa", "x"), repeat=3):
                    self.assertEqual(
                        locate(text, *words), reference(text, words), (text, words)
                    )

    def test_long_unresolved_is_bounded(self):
        self.assertEqual(locate("x" * 2000, *(["X"] * 600)), [None] * 600)
