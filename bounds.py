"""Scaling bounds for this deployment.

Two plain numbers, set here and nowhere else. The autoscaler reads both for its
scaling policy, and the entrypoint reads the minimum so Nginx has instances to
route to before the autoscaler starts. Nothing derives them, and nothing
downstream clamps them to something smaller.
"""

MIN_INSTANCES = 1
MAX_INSTANCES = 16
