# Regras de execução do NSS

- Trabalhe na etapa aprovada em ambiente isolado. Preserve alterações existentes e não troque o ambiente ativo sem aprovação explícita.
- Registre critérios de aceite antes de alterar comportamento. Mudanças em contratos de schema, autenticação ou interpretação epidemiológica exigem aprovação.
- Use revisão independente de QA em modo de leitura. Para metas de desempenho, solicite revisão independente da comparação e da evidência.
- Rode as verificações relevantes ao diff. Use PostgreSQL e Redis reais para os contratos críticos e testes de mutação dirigidos quando aplicáveis. Verificações não executadas ficam pendentes.
- Compare alternativas no mesmo snapshot e nas mesmas condições. Confirme paridade antes de medir desempenho.
- Registre no PR os comandos, resultados, achados e limitações. As verificações obrigatórias devem passar na revisão integrada. Não reduza critérios para contornar falhas.

## Pipeline

Consuma o schema do NSS-database. Preserve a transação entre fatos, publicações, revisão e lote vigente. Verifique a reconciliação Bronze, Silver, Gold e PostgreSQL. Execute a carga nacional por agravo e meça memória, swap e tempo por etapa. Use pytest e mutmut dirigido quando aplicáveis.

## Ferramentas no NixOS

Procure primeiro um `flake.nix` aplicável. Se o pacote de verificação não estiver declarado, use `nix-shell -p <pacote> --run '<comando>'` ou `nix shell nixpkgs#<pacote> --command <comando>` em vez de instalar globalmente; registre comando e versão e não altere o host ativo.

## Escopo aprovado desta fase

- Todos os testes de integração do pipeline usam o stack descartável `nss-v1`; para smoke tests, pode ser usado um recorte pequeno como Raiva e um ano com poucos casos.
- É permitido recriar os dados/volumes do `nss-v1` e aplicar o schema atual. Compatibilidade com cada commit anterior e migrations de upgrade não são critérios desta fase: não há primeira versão publicada com backend.
- O aceite é o snapshot atual funcionar de forma coerente e segura, sem relaxar as validações epidemiológicas e de integridade do pipeline.
- DT-10, DT-11 e DT-13 ficam por último.
