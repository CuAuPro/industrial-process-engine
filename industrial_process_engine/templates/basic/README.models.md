# __SERVICE_NAME__

Starter model: `__MODEL__`; example: `__STARTER__`. Configuration and the synthetic
demo match this model. Replace demo mappings with authoritative plant signals,
then update application fields, derived calculations, hooks and tests together.

For development with an IPE checkout beside this project:

```sh
python -m pip install -r requirements-dev.txt
python -m pytest
python tools/synthetic_demo.py --port 8081
```

The demo feeds synthetic data through the actual processor without MQTT/OPC UA
or historian connections and uses separate ignored `data/demo.db`. The API stays
open after the feed finishes; stop with Ctrl+C. Run `python main.py` for normal
operation. Starter MQTT topics target a local broker; configure real sources
before commissioning.

Inspect `/api/v1/catalog`, `/api/v1/snapshot`, `/api/v1/operational-events` and
`/docs` at http://127.0.0.1:8081. Snapshot separates runtime health, process state,
products, live readings, material presence and conditions. Select live context
once using input `semantic.category: context`; product fields belong to individual products.

`cycle` uses explicit membership and last-product-exit closure. `continuous`
tracks forward material and can retain downstream products. `transformation`
uses explicit run start/end and parent/child genealogy. The `rolling-mill`
example adds pass segmentation and both overall pass-count progress and current
pass distance progress. Overall ETA needs a suitable duration/rate model; it is
not inferred from an equal-pass percentage.

Keep credentials in ignored `.env`, copied from `.env.example`. Generic Docker
and pipeline files are provided; review registry, source and deployment settings
before using them. Current examples are commissioning references, not validated
plant lifecycle definitions.
