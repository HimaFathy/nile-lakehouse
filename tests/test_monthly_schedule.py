"""The monthly schedule asks for the previous month's partition."""
from datetime import datetime, timezone

from dagster import build_schedule_context

from nile_lakehouse.orchestration import TLC_MONTHS, defs, monthly_schedule

REPO = defs.get_repository_def()


def tick(when):
    return monthly_schedule.evaluate_tick(
        build_schedule_context(scheduled_execution_time=when, repository_def=REPO))


def test_first_of_year_asks_for_december_of_the_previous_year():
    result = tick(datetime(2025, 1, 3, 4, tzinfo=timezone.utc))
    assert [request.partition_key for request in result.run_requests] == ["2024-12"]


def test_mid_year_asks_for_the_previous_month():
    result = tick(datetime(2025, 7, 3, 4, tzinfo=timezone.utc))
    assert [request.partition_key for request in result.run_requests] == ["2025-06"]


def test_month_outside_the_declared_range_is_skipped():
    result = tick(datetime(2027, 3, 3, 4, tzinfo=timezone.utc))
    assert result.run_requests == []
    assert "2027-02" in result.skip_message


def test_declared_range_is_twenty_four_months():
    assert len(TLC_MONTHS) == 24
    assert TLC_MONTHS[0] == "2024-01" and TLC_MONTHS[-1] == "2025-12"
