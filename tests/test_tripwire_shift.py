"""Cutting an exclude strip off the frame edge must not move the tripwire line.

detect_main treats the line as infinite (a*x + b*y + c = 0) and keeps a person whose feet are on
the same side as the inside point. So the only thing the cut may do to the line is translate it.
"""

import unittest

from tests._support import ensure_numpy

ensure_numpy()

from person_crop import _shift_line_params, _split_edge_strips  # noqa: E402

W, H = 1920, 1080


def _side(line, x, y) -> int:
    """The detector's test (lineFromTwoPoints + lineEval in main.cpp): 1 inside, 0 outside."""
    x1, y1, x2, y2, ix, iy = line
    a, b, c = y1 - y2, x2 - x1, x1 * y2 - x2 * y1
    inside = a * ix + b * iy + c
    s = a * x + b * y + c
    return int(s >= 0) if inside >= 0 else int(s <= 0)


def _mismatches(line, zones, step=40):
    """Feet positions in the kept part of the frame that the cut classifies differently."""
    left, top, right, bottom, _mid = _split_edge_strips(zones, W, H)
    shifted = _shift_line_params(line, left, top)
    wrong = []
    for y in range(top, H - bottom, step):
        for x in range(left, W - right, step):
            if _side(line, x, y) != _side(shifted, x - left, y - top):
                wrong.append((x, y))
    return wrong


class TripwireShiftTest(unittest.TestCase):
    # A line drawn across the whole frame, edge to edge, with the store below it.
    EDGE_TO_EDGE = (0, 700, 1919, 300, 960, 900)

    def test_left_strip_does_not_turn_a_line_that_starts_at_the_left_edge(self):
        self.assertEqual(_mismatches(self.EDGE_TO_EDGE, [(0, 0, 400, H)]), [])

    def test_right_strip_does_not_turn_a_line_that_ends_at_the_right_edge(self):
        self.assertEqual(_mismatches(self.EDGE_TO_EDGE, [(W - 400, 0, W, H)]), [])

    def test_top_strip_does_not_turn_a_line_that_starts_at_the_top_edge(self):
        line = (500, 0, 1400, 1079, 300, 900)
        self.assertEqual(_mismatches(line, [(0, 0, W, 300)]), [])

    def test_bottom_strip_does_not_turn_a_line_that_ends_at_the_bottom_edge(self):
        line = (500, 0, 1400, 1079, 300, 900)
        self.assertEqual(_mismatches(line, [(0, H - 300, W, H)]), [])

    def test_line_drawn_inside_the_cut_strip_keeps_its_slope(self):
        """Both ends fall into the strip; squeezing them onto its edge makes the line vertical."""
        line = (50, 400, 350, 500, 900, 800)
        self.assertEqual(_mismatches(line, [(0, 0, 400, H)]), [])

    def test_line_clear_of_the_strip_is_only_moved(self):
        line = (600, 700, 1500, 300, 960, 900)
        self.assertEqual(_shift_line_params(line, 400, 100), (200, 600, 1100, 200, 560, 800))

    def test_no_line_stays_no_line(self):
        self.assertIsNone(_shift_line_params(None, 400, 0))


if __name__ == "__main__":
    unittest.main()
