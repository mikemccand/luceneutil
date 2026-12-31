"""Counts Lucene's open and closed GitHub pull requests, for the nightly github_pr_counts chart."""

import json
import time
import urllib.parse
import urllib.request

SEARCH_URL = "https://api.github.com/search/issues"
ATTEMPT_COUNT = 3
RETRY_SLEEP_SEC = 30
TIMEOUT_SEC = 30

# corrected counts for the nights when scraping github.com's html went wrong:
#   - 2022-09-11 to 2022-10-26: no closed count, since it crossed 1,000 and gained a comma
#   - 2026-04-27 and 2026-04-28: github's page briefly showed bogus counts (0 open, 0 closed; then 147 open, 1412 closed)
#   - since 2026-09-22: neither count, since the page changed and our regexps stopped matching
# these are recomputed from each pull request's created/closed time, as of the start of that night's run.  they
# match the good scraped nights around them to within one or two (a re-opened pull request can cause a difference).
# maps date -> (open count, closed count)
CORRECTIONS = {
  "2022-09-11": (96, 1000),
  "2022-09-12": (97, 1001),
  "2022-09-13": (97, 1003),
  "2022-09-14": (96, 1004),
  "2022-09-15": (97, 1006),
  "2022-09-16": (96, 1007),
  "2022-09-17": (96, 1007),
  "2022-09-18": (99, 1007),
  "2022-09-19": (99, 1009),
  "2022-09-20": (98, 1014),
  "2022-09-21": (98, 1018),
  "2022-09-22": (99, 1020),
  "2022-09-23": (101, 1021),
  "2022-09-24": (101, 1025),
  "2022-09-25": (99, 1029),
  "2022-09-26": (97, 1035),
  "2022-09-27": (96, 1039),
  "2022-09-28": (95, 1040),
  "2022-09-29": (95, 1042),
  "2022-09-30": (95, 1042),
  "2022-10-01": (94, 1044),
  "2022-10-02": (94, 1046),
  "2022-10-03": (94, 1047),
  "2022-10-04": (93, 1048),
  "2022-10-06": (91, 1051),
  "2022-10-07": (92, 1051),
  "2022-10-09": (93, 1051),
  "2022-10-10": (93, 1051),
  "2022-10-11": (93, 1051),
  "2022-10-12": (96, 1051),
  "2022-10-13": (96, 1055),
  "2022-10-14": (96, 1055),
  "2022-10-15": (94, 1058),
  "2022-10-16": (95, 1058),
  "2022-10-17": (96, 1059),
  "2022-10-18": (96, 1062),
  "2022-10-19": (92, 1066),
  "2022-10-20": (93, 1067),
  "2022-10-21": (92, 1068),
  "2022-10-22": (92, 1068),
  "2022-10-23": (92, 1068),
  "2022-10-24": (91, 1070),
  "2022-10-25": (94, 1071),
  "2022-10-26": (95, 1075),
  "2026-04-27": (298, 3883),
  "2026-04-28": (300, 3885),
  "2026-10-05": (370, 4475),
  "2026-10-11": (375, 4502),
  "2026-10-12": (378, 4506),
  "2026-10-27": (408, 4549),
  "2026-10-28": (414, 4553),
  "2026-10-30": (408, 4572),
  "2026-10-31": (410, 4572),
  "2026-11-01": (409, 4574),
  "2026-11-02": (409, 4581),
  "2026-11-13": (424, 4613),
  "2026-11-14": (423, 4616),
  "2026-11-15": (425, 4617),
  "2026-11-16": (423, 4622),
  "2026-11-17": (423, 4625),
  "2026-11-18": (425, 4628),
  "2026-11-19": (422, 4637),
  "2026-11-20": (425, 4639),
  "2026-11-21": (426, 4640),
  "2026-11-22": (427, 4641),
  "2026-11-23": (426, 4647),
  "2026-11-24": (424, 4653),
  "2026-11-25": (432, 4654),
  "2026-11-26": (431, 4659),
  "2026-11-27": (429, 4663),
  "2026-11-28": (429, 4663),
  "2026-11-29": (429, 4663),
  "2026-11-30": (425, 4675),
  "2026-12-01": (422, 4682),
  "2026-12-02": (422, 4692),
  "2026-12-03": (419, 4699),
  "2026-12-04": (424, 4699),
  "2026-12-05": (424, 4699),
  "2026-12-06": (428, 4702),
  "2026-12-07": (426, 4706),
  "2026-12-08": (410, 4727),
  "2026-12-10": (411, 4733),
  "2026-12-11": (409, 4738),
  "2026-12-12": (408, 4740),
  "2026-12-14": (407, 4741),
  "2026-12-15": (409, 4742),
  "2026-12-16": (413, 4746),
  "2026-12-17": (413, 4749),
  "2026-12-18": (416, 4751),
  "2026-12-19": (418, 4752),
  "2026-12-21": (420, 4755),
  "2026-12-22": (424, 4759),
  "2026-12-23": (431, 4767),
  "2026-12-24": (433, 4767),
  "2026-12-25": (434, 4767),
  "2026-12-26": (434, 4767),
  "2026-12-27": (434, 4767),
  "2026-12-29": (436, 4768),
  "2026-12-30": (435, 4774),
  "2026-12-31": (438, 4781),
}


def count_pull_requests(state):
  """Returns how many apache/lucene pull requests are in this state ("open" or "closed"), or None if github won't say."""
  params = urllib.parse.urlencode({"q": f"repo:apache/lucene is:pr is:{state}", "per_page": 1})
  request = urllib.request.Request(f"{SEARCH_URL}?{params}", headers={"Accept": "application/vnd.github+json", "User-Agent": "luceneutil"})

  for attempt in range(ATTEMPT_COUNT):
    if attempt > 0:
      time.sleep(RETRY_SLEEP_SEC)
    try:
      with urllib.request.urlopen(request, timeout=TIMEOUT_SEC) as response:
        result = json.load(response)
    except (OSError, ValueError) as e:
      # OSError covers http errors, refused connections and timeouts; ValueError covers malformed json
      print(f"WARNING: failed to count {state} GitHub pull requests (attempt {attempt + 1} of {ATTEMPT_COUNT}): {e}")
      continue
    # github sets incomplete_results when its search timed out, and then the count is too low
    if not result.get("incomplete_results", True) and "total_count" in result:
      return result["total_count"]
    print(f"WARNING: GitHub returned an incomplete count of {state} pull requests (attempt {attempt + 1} of {ATTEMPT_COUNT})")

  return None


def count_open_and_closed():
  """Returns (open count, closed count).  Either is None if it could not be fetched: this must never fail the nightly run."""
  open_count = count_pull_requests("open")
  closed_count = count_pull_requests("closed")
  print(f"GitHub pull request counts: {open_count} open, {closed_count} closed")
  return open_count, closed_count


def correct(date, open_count, closed_count):
  """Returns the (open count, closed count) to chart for this night (YYYY-MM-DD), replacing what it recorded if we know that was wrong."""
  return CORRECTIONS.get(date, (open_count, closed_count))
