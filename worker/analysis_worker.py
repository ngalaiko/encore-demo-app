"""Consume job submissions in the analysis Worker."""

import encore
from main import job_subscription  # Registers the Worker subscription.


if __name__ == "__main__":
    encore.run()
