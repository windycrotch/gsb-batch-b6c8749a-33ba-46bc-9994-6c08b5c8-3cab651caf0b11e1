# Puts RowVoyage back to 0.14.0 by hand, outside Palier.
sed -i 's|image: ghcr.io/kolapsis/rame:.*|image: ghcr.io/kolapsis/rame:0.14.0|' /apps/rowvoyage/compose.yaml
(cd /apps/rowvoyage && docker compose up -d --wait)
docker inspect rowvoyage-app-1 --format 'app: {{.Config.Image}} {{.State.Status}}'
