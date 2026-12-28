"""What a bucket name addresses: a bucket, an access point, a directory bucket.

AWS accepts four things where a bucket name goes. An ordinary name and an
access point alias are DNS labels and go to the regional endpoint. An access
point ARN and an S3 Express directory bucket each have a host of their own,
which the name (and, for the ARN, the region inside it) decides.
"""

import re
from urllib.parse import urlparse

GENERAL = ""
ACCESS_POINT = "access point"
ALIAS = "access point alias"
DIRECTORY = "directory bucket"

# Regions with S3 Express One Zone. Only used to decide where listing the
# directory buckets is worth a request: elsewhere the control host does not
# resolve, and finding that out takes a round of retries. A directory bucket
# of any other region still opens by name.
EXPRESS_REGIONS = frozenset((
    "us-east-1", "us-east-2", "us-west-2", "ap-south-1", "ap-northeast-1",
    "eu-west-1", "eu-north-1"))

_ARN_LOCATION = re.compile(
    r"^(?P<arn>arn:[\w-]+:s3[\w-]*:[\w-]*:\d*:"
    r"(?:outpost[/:][^/:]+[/:])?accesspoint[/:][^/:]+)(?:/(?P<key>.*))?$",
    re.DOTALL)
_BUCKET_ARN = re.compile(r"^arn:[\w-]+:s3:::(?P<rest>[^:/][^:]*)$", re.DOTALL)
_ACCESS_POINT_ARN = re.compile(
    r"^arn:(?P<partition>aws[\w-]*):s3:(?P<region>[a-z]{2}(?:-[a-z]+)+-\d+):"
    r"(?P<account>\d{12}):accesspoint[/:](?P<name>[a-z0-9][a-z0-9-]{1,48}[a-z0-9])$")
_DIRECTORY = re.compile(
    r"^[a-z0-9][a-z0-9-]*--(?P<zone>[a-z0-9]+(?:-[a-z0-9]+)*-az\d+)--x-s3$")
_DIRECTORY_ACCESS_POINT = re.compile(r"^.+--[a-z0-9-]+-az\d+--xa-s3$")
_ZONE_REGION = re.compile(
    r"^(?P<area>[a-z]{2})(?P<gov>g)?(?P<side>ne|nw|se|sw|n|s|e|w|c)(?P<n>\d+)-")
_SIDES = {"n": "north", "s": "south", "e": "east", "w": "west",
          "c": "central", "ne": "northeast", "nw": "northwest",
          "se": "southeast", "sw": "southwest"}
_AWS_SUFFIXES = (".amazonaws.com", ".amazonaws.com.cn")


def split_location(text) -> tuple:
    """
    ``(bucket, key)`` of an address without its scheme.

    An access point ARN holds a slash of its own. It is returned in the
    spelling with a colon there, which S3 takes as the same ARN and which
    leaves "bucket/key" splittable everywhere else.
    """
    raw = str(text or "")
    match = _ARN_LOCATION.match(raw)
    if match:
        return match["arn"].replace("/", ":"), match["key"] or ""
    match = _BUCKET_ARN.match(raw)
    if match:
        raw = match["rest"]
    bucket, _, key = raw.partition("/")
    return bucket, key


def bucket_name(text) -> str:
    """A bucket as typed into a form, in the spelling the app uses."""
    raw = str(text or "").strip()
    if not raw.startswith("arn:"):
        return raw
    return split_location(raw)[0]


def is_arn(name) -> bool:
    return str(name or "").startswith("arn:")


def is_aws_host(endpoint) -> bool:
    try:
        host = (urlparse(str(endpoint or "")).hostname or "").lower()
    except ValueError:
        return False
    return host.endswith(_AWS_SUFFIXES)


def location_kind(name, endpoint) -> str:
    """
    What *name* is on *endpoint*.

    The shapes are AWS's own naming rules, so on another server a bucket that
    happens to look like a directory bucket is an ordinary one.
    """
    name = str(name or "")
    if is_arn(name):
        return ACCESS_POINT
    if not is_aws_host(endpoint):
        return GENERAL
    if _DIRECTORY.match(name):
        return DIRECTORY
    if name.endswith("-s3alias"):
        return ALIAS
    return GENERAL


def location_problem(name, endpoint) -> str:
    """Why *name* cannot be opened on *endpoint*, or ""."""
    name = str(name or "")
    if _DIRECTORY_ACCESS_POINT.match(name) and is_aws_host(endpoint):
        return ("Access points of directory buckets are not supported; open "
                "the directory bucket itself.")
    if not is_arn(name):
        return ""
    if not is_aws_host(endpoint):
        return ("An access point ARN names something in AWS; this profile's "
                f"endpoint is {endpoint or 'not set'}.")
    if ":s3-outposts:" in name:
        return "S3 on Outposts access points are not supported."
    if ":s3-object-lambda:" in name:
        return ("Object Lambda access points cannot be listed or written; "
                "open the access point behind it.")
    if name.endswith(".mrap"):
        return ("Multi-Region Access Points are not supported; open one of "
                "its buckets, or an access point of one region.")
    if not _ACCESS_POINT_ARN.match(name):
        return ("Not an access point ARN. Expected "
                "arn:aws:s3:REGION:ACCOUNT:accesspoint/NAME.")
    return ""


def is_access_point(name) -> bool:
    """An access point by ARN or by alias; both stand for another bucket."""
    return is_arn(name) or str(name or "").endswith("-s3alias")


def may_be_same_bucket(left, right) -> bool:
    """
    Whether two names could address the same objects.

    An access point does not say which bucket it is in front of, and asking
    takes a permission of its own, so it counts as possibly any bucket. For
    whoever is about to delete what was copied, "possibly" has to mean yes.
    """
    left, right = str(left or ""), str(right or "")
    return left == right or is_access_point(left) or is_access_point(right)


def slashed_arn(name) -> str:
    """The documented spelling of an access point ARN, for a copy source."""
    head, sep, tail = str(name or "").partition(":accesspoint:")
    return f"{head}:accesspoint/{tail}" if sep else str(name or "")


def zone_region(zone) -> str:
    """The region of an Availability Zone ID ("usw2-az1" -> "us-west-2")."""
    match = _ZONE_REGION.match(str(zone or ""))
    if not match:
        return ""
    middle = ("gov-" if match["gov"] else "") + _SIDES[match["side"]]
    return f"{match['area']}-{middle}-{match['n']}"


def location_region(name) -> str:
    """The region *name* itself states, or ""."""
    match = _ACCESS_POINT_ARN.match(str(name or ""))
    if match:
        return match["region"]
    match = _DIRECTORY.match(str(name or ""))
    return zone_region(match["zone"]) if match else ""


def directory_endpoint(name) -> str:
    """The zonal endpoint a directory bucket is served from."""
    zone = _DIRECTORY.match(name)["zone"]
    return f"https://s3express-{zone}.{zone_region(zone)}.amazonaws.com"


def directory_control_endpoint(region) -> str:
    return f"https://s3express-control.{region}.amazonaws.com"


def is_directory_endpoint(endpoint) -> bool:
    try:
        host = (urlparse(str(endpoint or "")).hostname or "").lower()
    except ValueError:
        return False
    return host.startswith("s3express-") and host.endswith(_AWS_SUFFIXES)


def location_url(name) -> str:
    """The base URL of an access point or directory bucket, or ""."""
    match = _ACCESS_POINT_ARN.match(str(name or ""))
    if match:
        suffix = ("amazonaws.com.cn" if match["partition"] == "aws-cn"
                  else "amazonaws.com")
        return (f"https://{match['name']}-{match['account']}.s3-accesspoint."
                f"{match['region']}.{suffix}")
    if _DIRECTORY.match(str(name or "")):
        return directory_endpoint(name).replace("https://", f"https://{name}.")
    return ""
