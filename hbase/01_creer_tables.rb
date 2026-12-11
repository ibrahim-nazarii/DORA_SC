# =====================================================================
# Projet DORA - HBase : création des 4 tables d'accès rapide
# Lancement : DORA_NS=dora hbase shell -n hbase/01_creer_tables.rb
#
# Les tables sont SUPPRIMÉES puis RECRÉÉES : HBase reflète toujours la
# dernière exécution du pipeline (les exports Spark sont recalculés en entier).
# Une seule famille courte par table : chaque nom de famille est répété dans
# chaque cellule stockée, et chaque famille = des fichiers séparés.
# =====================================================================
ns = ENV['DORA_NS'] || 'dora'

begin
  create_namespace ns
rescue => e
  puts "namespace #{ns} : existe déjà"
end

%w[incidents app_status events_by_request sla_breaches_recent].each do |t|
  begin
    disable "#{ns}:#{t}"
    drop "#{ns}:#{t}"
    puts "#{ns}:#{t} supprimée (sera recréée)"
  rescue => e
    # la table n'existait pas encore
  end
end

# Recherche d'un incident par identifiant / incidents d'une application sur une période
#   RowKey : app_id#AAAA-MM-JJ#règle  -> scan par préfixe 'payment-api#2026-01'
create "#{ns}:incidents", {NAME => 'i', VERSIONS => 1}

# Dernier statut connu d'une application (12 lignes, lues en permanence)
#   RowKey : app_id ; 5 versions = on garde les 5 derniers états chargés
create "#{ns}:app_status", {NAME => 's', VERSIONS => 5}

# Retrouver une requête en échec (5xx) par son request_id
#   RowKey : request_id RENVERSÉ -> commence par un chiffre 0-9 réparti uniformément
#   10 régions dès la création (pré-découpage) : les écritures se répartissent
create "#{ns}:events_by_request", {NAME => 'e', VERSIONS => 1},
       SPLITS => ['1', '2', '3', '4', '5', '6', '7', '8', '9']

# Derniers dépassements SLA d'une application (les plus récents d'abord)
#   RowKey : app_id#(9999999999 - epoch)#request_id
create "#{ns}:sla_breaches_recent", {NAME => 'b', VERSIONS => 1}

list_namespace_tables ns
exit
