# Updates RowVoyage from 0.14.0 to TARGET behind Traefik, and asks Traefik and the app for the home page before and after.
TARGET=${TARGET:-0.15.0}
state() {
	docker inspect rowvoyage-app-1 --format '  app: {{.Config.Image}} {{.State.Status}} restarts={{.RestartCount}} networks={{range $k, $v := .NetworkSettings.Networks}}{{$k}} {{end}}'
	docker inspect rowvoyage-app-1 --format '  rule: {{index .Config.Labels "traefik.http.routers.rame.rule"}} config-hash={{index .Config.Labels "com.docker.compose.config-hash"}}'
	echo "  routers: $(docker exec traefik-traefik-1 wget -qO- http://127.0.0.1:8080/api/http/routers | python3 -c 'import json, sys; print(" ".join(r["name"] + "=" + r["status"] for r in json.load(sys.stdin)))')"
	echo "  through Traefik: $(curl -sk -o /dev/null -w '%{http_code}' --max-time 5 https://10.10.50.10:8443/), app on the traefik network: $(docker exec traefik-traefik-1 wget -S -O /dev/null http://rowvoyage-app-1:8080/ 2>&1 | awk '/HTTP\//{print $2}' | tail -1)"
}
echo "before:"; state
rescan rowvoyage
$PALIER exec -T palier palier postpone rowvoyage "$(date -u -d tomorrow +%F)" >/dev/null
for v in $($PALIER exec -T palier palier show rowvoyage --json | python3 -c 'import json, sys; [print(r["tag"]) for s in json.load(sys.stdin)["stack"]["services"] if s["name"] == "app" for r in (s.get("available") or []) + (s.get("maturing") or [])]' | grep -vx "$TARGET"); do
	$PALIER exec -T palier palier ignore rowvoyage app "$v" >/dev/null
done
$PALIER exec -T palier palier accept rowvoyage app "$TARGET" >/dev/null || true
rescan rowvoyage
apply_and_report rowvoyage
sleep 10
echo "after:"; state
echo "what compose would do with the files of the stack:"
(cd /apps/rowvoyage && docker compose --dry-run up -d 2>&1 | sed 's/^/  /')
