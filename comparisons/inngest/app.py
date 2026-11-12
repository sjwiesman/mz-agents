"""The Inngest client every scenario registers its functions on.

Serve with a web framework, for example
`inngest.fast_api.serve(app, client, [*s2c_chargeback.FUNCTIONS, *s3c_delivery.FUNCTIONS])`.
"""

from __future__ import annotations

import inngest

client = inngest.Inngest(app_id="support")
