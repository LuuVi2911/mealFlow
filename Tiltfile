# Local Kubernetes development workflow. Tilt refuses remote contexts by default.
namespace = os.getenv('MEALFLOW_NAMESPACE', 'mealflow')
trusted = os.getenv('MEALFLOW_TRUSTED_PROXIES', '10.244.0.0/16')
if namespace != 'mealflow':
    fail('Tilt development namespace must be mealflow')
local('python3 -B k8s/cluster_secrets.py --namespace mealflow')
watch_file('k8s/render.py')
watch_file('k8s/cluster_secrets.py')
watch_file('scripts/bootstrap-runtime-role.sql')
watch_file('delivery-service/cmd/delivery-service/route-fixture-v1.json')
watch_file('scripts/fixtures/demo-drivers-v1.json')
k8s_yaml(local(['python3', '-B', 'k8s/render.py', '--trusted-proxies', trusted]))
services = ['user', 'order', 'payment', 'restaurant', 'delivery', 'notification', 'search']
update_settings(max_parallel_updates=int(os.getenv('MEALFLOW_TILT_PARALLEL_UPDATES', '2')))
for name in services:
    module = name + '-service'
    migrations = listdir(module + '/internal/repository/migrations')
    versions = [int(path.split('/')[-1].split('_')[0]) for path in migrations if path.endswith('.up.sql')]
    version = max(versions)
    docker_build('mealflow/' + module + ':dev', '.', build_args={'SERVICE': module}, only=[module, 'contracts', 'Dockerfile', '.dockerignore'])
    k8s_resource(name + '-migrate-v' + str(version), resource_deps=[name + '-db'])
    deps = [name + '-migrate-v' + str(version), 'kafka-topics']
    if name == 'search':
        deps.append('elasticsearch')
    k8s_resource(module, resource_deps=deps)
k8s_resource('kafka-topics', resource_deps=['kafka'])
docker_build('mealflow/api-gateway:dev', '.', build_args={'SERVICE': 'api-gateway'}, only=['api-gateway', 'contracts', 'Dockerfile', '.dockerignore'])
k8s_resource('api-gateway', resource_deps=[name + '-service' for name in services])
k8s_resource('mealflow-ingress', resource_deps=['api-gateway'], port_forwards=['8443:8443'])
