"""Clearing changed objects out of the CloudFront cache in front of a bucket."""

import uuid

from core.cdn import invalidation_paths, parse_path_map


class CdnMixin:
    """CloudFront invalidations, for profiles that name a distribution."""

    # On the model, not the window: a copy to another profile changes what
    # that profile's distribution serves.
    cdn_distribution = ""
    cdn_path_map = ""

    def set_cdn(self, distribution, path_map=""):
        """The distribution to keep in step with this bucket; "" for none."""
        self.cdn_distribution = str(distribution or "").strip()
        self.cdn_path_map = str(path_map or "").strip()

    def cdn_unavailable_reason(self) -> str:
        """Why nothing can be invalidated for this profile, or ""."""
        if not self.cdn_distribution:
            return ("This profile names no CloudFront distribution. Add its "
                    "ID in the profile's settings.")
        if not self.is_aws_endpoint():
            return ("CloudFront is an AWS service, and this profile's keys "
                    f"are for {self.endpoint_url or 'a custom endpoint'}.")
        return ""

    def cdn_paths(self, changes) -> list:
        """The invalidation paths for ``core.cdn.changed_keys`` rows."""
        return invalidation_paths(changes, parse_path_map(self.cdn_path_map))

    def invalidate_cdn(self, paths) -> str:
        """Ask CloudFront to forget *paths*; returns the invalidation's ID."""
        self._guard_write()
        reason = self.cdn_unavailable_reason()
        if reason:
            raise ValueError(reason)
        paths = list(paths)
        if not paths:
            raise ValueError("No paths to invalidate.")
        reply = self._control_client("cloudfront").create_invalidation(
            DistributionId=self.cdn_distribution,
            InvalidationBatch={
                "Paths": {"Quantity": len(paths), "Items": paths},
                "CallerReference": f"s3duck-{uuid.uuid4()}",
            })
        return str((reply.get("Invalidation") or {}).get("Id") or "")
