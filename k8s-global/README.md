# Cluster global (UMa) – grupo11

Manifestos para o cluster partilhado da universidade. O ArgoCD do professor
aplica esta pasta no namespace `grupo11`. As tags das imagens vêm de
`k8s/kustomization.yaml` (atualizadas pela CI), por isso cada commit no `main`
chega ao cluster local **e** ao global.

> O acesso só funciona dentro da rede da UMa ou por VPN.
> As palavras-passe estão no documento do professor e **não** vão para o Git.

## Criar a aplicação no ArgoCD (uma vez)

1. Abrir http://argocd.10.2.15.161.nip.io e entrar com o utilizador `grupo11`.
2. **+ New App**:
   - Application Name: `ticketmei`
   - Project: `grupo11`
   - Sync Policy: **Automatic** (com *Self Heal*)
   - Repository URL: `https://github.com/JoaoCatanho/Projeto_Sistemas_Distribuidos.git`
   - Revision: `main`
   - Path: `k8s-global`
   - Cluster URL: `https://kubernetes.default.svc`
   - Namespace: `grupo11`
3. **Create** e esperar por **Synced** + **Healthy** (PVC a verde = Bound).

## O que muda em relação a `k8s/`

| No cluster local (`k8s/`)          | No cluster global (`k8s-global/`)                          |
|------------------------------------|------------------------------------------------------------|
| namespace `ticketmei`              | namespace `grupo11` (criado pelo professor)                 |
| RabbitMQ próprio                   | RabbitMQ partilhado `rabbitmq.rabbitmq-system`, vhost `/grupo11`, Secret `grupo11-user-user-credentials` |
| Prometheus + Grafana próprios      | Prometheus/Grafana do cluster: `ServiceMonitor` + `NetworkPolicy` |
| cAdvisor                           | removido (privileged/hostPath proibidos)                    |
| contentores como root              | PSA *restricted*: `runAsNonRoot`, uid 1000, `fsGroup`        |
| PVC na StorageClass por defeito    | PVC em `nfs-csi`                                            |
| acesso por port-forward            | Ingress: http://ticketmei-grupo11.10.2.15.161.nip.io        |

## Testar

```powershell
Invoke-RestMethod http://ticketmei-grupo11.10.2.15.161.nip.io/events
```

Grafana do cluster: http://grafana.10.2.15.161.nip.io (importar os dashboards
na pasta do grupo11). No Prometheus, os alvos aparecem como
`serviceMonitor/grupo11/ticketmei-monitor`.

Ver o resultado do Kustomize sem aplicar nada: `kubectl kustomize k8s-global`.
