# Dispatch en Kubernetes

Un StatefulSet de tres nodos (`dispatch-0`, `dispatch-1`, `dispatch-2`). El nombre del pod es el ID del nodo, y el DNS estable es `<pod>.dispatch.dispatch.svc.cluster.local`.

## 1. Imagen

Publica la imagen del `Dockerfile` en tu registro y sustituye `IMAGE` en `dispatch.yaml`. Usa una etiqueta de versión, no `latest`:

```
docker build -t <registro>/dispatch:0.0.2 .
docker push <registro>/dispatch:0.0.2
```

## 2. Certificados y keyring (en la máquina de la CA)

Cada pod necesita su certificado con su DNS en la SAN. El keyring es el mismo para los tres.

```
for i in 0 1 2; do
  dispatch-pki node -ca ./pki -id dispatch-$i \
    -dns dispatch-$i.dispatch.dispatch.svc.cluster.local -out ./k8s
done
cp ./pki/ca/ca.pem ./k8s/ca.pem
cp ./pki/keyring.json ./k8s/keyring.json   # keyring de cifrado de blobs
```

`./k8s` contiene `dispatch-0.pem`, `dispatch-0.key`, … y `ca.pem`, `keyring.json`. La CA (`ca.key`) no sale de la CA.

## 3. Aplicar

```
kubectl create namespace dispatch
kubectl label namespace dispatch dispatch-client=true   # namespaces desde los que se llama a la API
kubectl -n dispatch create secret generic dispatch-pki --from-file=./k8s
kubectl apply -f dispatch.yaml
kubectl -n dispatch rollout status statefulset/dispatch
```

Los archivos de `./k8s` deben ser legibles solo por quien opera el cluster. Borra la copia local cuando el secreto esté creado.

## 4. Comprobar

```
kubectl -n dispatch get pods -o wide
kubectl -n dispatch logs dispatch-0 | head
kubectl -n dispatch port-forward svc/dispatch-api 8443:8443 &
```

Para llamar a la API desde fuera del cluster, el certificado del nodo debe incluir el nombre por el que se llama (por ejemplo `localhost`). Si no, la verificación TLS falla. Lo normal es llamar desde dentro del cluster, a `https://dispatch-api.dispatch.svc:8443`, con un certificado de cliente o de administrador.

## Notas

- **Estado no probado en un cluster real.** Los manifiestos se han validado en sintaxis, pero no se han aplicado.
- **Rotar un certificado de nodo** significa regenerar el secreto y reiniciar ese pod. Rotar el keyring exige un procedimiento aparte.
- **`-bootstrap`** solo lo lleva `dispatch-0`, y dispatchd lo ignora si el pod ya tiene estado.
- **Persistencia:** cada pod tiene un PVC de 5 GiB. Borrar el StatefulSet no borra los PVC.
