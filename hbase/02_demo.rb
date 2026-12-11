# =====================================================================
# Projet DORA - HBase : démonstration des accès rapides
# Lancement : DORA_NS=dora hbase shell -n hbase/02_demo.rb
# =====================================================================
ns = ENV['DORA_NS'] || 'dora'

puts "\n=== Volumes chargés"
%w[incidents app_status events_by_request sla_breaches_recent].each do |t|
  count "#{ns}:#{t}", INTERVAL => 100000
end

puts "\n=== 1. Un incident par son identifiant (GET)"
get "#{ns}:incidents", 'payment-api#2025-12-07#R1'

puts "\n=== 2. Les incidents de payment-api en janvier 2026 (SCAN par préfixe)"
scan "#{ns}:incidents", {ROWPREFIXFILTER => 'payment-api#2026-01',
                         COLUMNS => ['i:rule', 'i:observed_rate', 'i:severity']}

puts "\n=== 3. Dernier statut connu d'une application (GET)"
get "#{ns}:app_status", 'ticketing-api'

puts "\n=== 4. Une requête en échec par son request_id (GET sur la clé renversée)"
get "#{ns}:events_by_request", 'req-20260115-00009317'.reverse

puts "\n=== 5. Les 5 derniers dépassements SLA de crm-sync (SCAN préfixe + LIMIT)"
scan "#{ns}:sla_breaches_recent", {ROWPREFIXFILTER => 'crm-sync#', LIMIT => 5,
                                   COLUMNS => ['b:event_ts', 'b:response_time_ms', 'b:sla_ms_applied']}

puts "\n=== 6. Répartition des régions de events_by_request (pré-découpage)"
list_regions "#{ns}:events_by_request"
exit
