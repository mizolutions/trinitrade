"""Environment-aware resource naming helper (#529, RFC #516).

Centralizes how physical resource names (ECS cluster, RDS identifier,
SNS topic, ECR repo, CloudWatch alarms, Secrets Manager names, CodeBuild
projects, …) are derived from a base name plus the deployment
``env_name``.

Contract — **prod is byte-identical to the pre-#529 hard-coded names**:

    env_name == "prod"  -> base               (NO suffix, NEVER changes)
    env_name == "staging" -> f"{base}-staging"
    env_name == <other>   -> f"{base}-{env}"

This invariant is load-bearing: PROD already owns physical resources
named ``trading-cluster``, ``trading-db``, ``trading-alarms`` etc., and a
CloudFormation rename would force-replace live infrastructure. The
``prod`` branch must therefore return ``base`` unchanged forever.

Usage::

    from stacks.naming import resource_name

    cluster_name = resource_name("trading-cluster", env_name)
    # prod    -> "trading-cluster"
    # staging -> "trading-cluster-staging"
"""

from __future__ import annotations

#: The single environment whose resources carry no suffix. PROD owns the
#: canonical un-suffixed physical names; renaming them would force-replace
#: live infrastructure, so this branch is immutable.
_UNSUFFIXED_ENV = "prod"


def resource_name(base: str, env_name: str) -> str:
    """Return the env-scoped physical name for ``base``.

    ``prod`` returns ``base`` unchanged (see module docstring for why this
    invariant must never change). Every other environment appends
    ``-{env_name}``.

    Args:
        base: The canonical PROD resource name, e.g. ``"trading-cluster"``.
        env_name: Deployment environment selector (``"prod"``,
            ``"staging"``, ``"sandbox"``, …).

    Returns:
        ``base`` for prod, otherwise ``f"{base}-{env_name}"``.

    Raises:
        ValueError: if ``base`` or ``env_name`` is empty.
    """
    if not base:
        raise ValueError("resource_name: base must be a non-empty string")
    if not env_name:
        raise ValueError("resource_name: env_name must be a non-empty string")
    if env_name == _UNSUFFIXED_ENV:
        return base
    return f"{base}-{env_name}"
