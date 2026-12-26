from tools.benchmarks.ems_kernel import bracket, overlap


def test_nested_interrupts_are_clipped_and_not_double_counted():
    assert overlap([(35, 45), (2, 21), (11, 24), (12, 17), (44, 55)], 10, 40) == 19
    assert overlap([(9, 10), (20, 30)], 10, 20) == 0


def test_kernel_correlation_requires_both_sides_and_no_migration():
    switch = [(1, 24, 1), (50, 24, -1)]
    assert bracket(switch, 10, 40, 24)
    assert not bracket(switch, 10, 40, 25)
    assert not bracket(switch[:1], 10, 40, 24)
    assert not bracket(switch[1:], 10, 40, 24)
    assert not bracket([switch[0], (20, 24, -1), (30, 24, 1), switch[1]], 10, 40, 24)
