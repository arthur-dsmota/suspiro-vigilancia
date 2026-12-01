# SUSpiro Vigilância — Monitoramento de SRAG
**Aplicação online:** [https://suspiro-vigilancia.onrender.com]

Aplicação web para análise e monitoramento epidemiológico de Síndrome Respiratória Aguda Grave (SRAG) no Brasil, cruzando notificações públicas do OpenDataSUS com estimativas populacionais do IBGE em PostgreSQL (Supabase).

- **Dupla:** Arthur Mota e João Roberto Monteiro — Programação Web, sistema nº 2 do enunciado (docs/atividade.pdf)
> Projeto acadêmico. **Não é um serviço oficial do SUS ou do Ministério da Saúde.** Informativo: não substitui atendimento de saúde, não faz diagnóstico nem agendamento. Em emergência, ligue **192 (SAMU)**.
---

## 1. Especificação do Projeto

* **Nome:** SUSpiro Vigilância
* **Público-alvo:** gestores de vigilância epidemiológica, profissionais e estudantes da área da saúde, pesquisadores e cidadãos interessados no panorama estadual de SRAG.
* **Arquitetura e Segurança:** as credenciais do PostgreSQL (`DATABASE_URL`) ficam isoladas no servidor em `.env` (ignorado no `.gitignore`) e nunca são expostas no navegador. O servidor Flask consulta o banco e entrega HTML/JSON ao front-end.
* **Telas / Evolução em fatias:**
  1. **Fatia 1 (implementada):** tabela epidemiológica por Unidade da Federação (UF) com totais gerais, filtros por UF e agente etiológico, população IBGE, casos, óbitos, incidência por 100 mil habitantes e letalidade (%).
  2. **Fatia 2 (implementada):** endpoints de série semanal (`/api/serie-semanal`), distribuição por agente/faixa etária (`/api/distribuicao`) e consolidado (`/api/dashboard`), integrados ao painel principal em `/` com indicadores de pico semanal, limiar sazonal (`historico_sazonal`), tabela por agente e tabela por faixa etária.
  3. **Fatia 3 (implementada):** filtro por ano epidemiológico (com suporte multi-ano do IBGE), gráficos interativos em Chart.js (série semanal com limiar sazonal, distribuição por agente etiológico e faixa etária), aba de Orientação (grupos de risco, calendário vacinal e sinais de alerta carregados de content/), sinalização de semana recente incompleta e exibição da data de coleta e status do Plano B no rodapé.

---

## 2. Fontes de Dados Oficiais e Plano B

### A. OpenDataSUS (Notificações de SRAG - Nível C)
* **Portais oficiais:** [OpenDataSUS](https://opendatasus.saude.gov.br/) / [Portal de Dados Abertos do SUS](https://dadosabertos.saude.gov.br/)
* **Conjunto de dados:** Banco de Dados de Síndrome Respiratória Aguda Grave (SRAG / SIVEP-Gripe — séries 2024, 2025 e 2026; arquivos processados em `raw/`: `INFLUD24-23-03-2026.csv`, `INFLUD25-23-11-2026.csv` e `INFLUD26-23-11-2026.csv`)
* **Documentação:** `dicionario-de-dados-2019-a-2025.pdf` (disponível neste repositório)

### B. IBGE Agregados / SIDRA (População Residente - Nível A)
* **Endpoint GET:**
  `https://servicodados.ibge.gov.br/api/v3/agregados/6579/periodos/2024|2025|2026/variaveis/9324?localidades=N3[all]`
* **Parâmetros da requisição:**
  * `agregados/6579`: Tabela de Estimativas de População (EstimaPop).
  * `periodos/2024|2025|2026`: Anos de referência alinhados à série do CSV.
  * `variaveis/9324`: População residente estimada (unidade: Pessoas).
  * `localidades=N3[all]`: Nível geográfico 3 (todas as 27 Unidades da Federação).

### C. Plano B (Fallback Offline)
* `populacao_ibge.json`: cópia local da resposta real do IBGE para uso sem dependência de rede no ETL.
* `data/srag_resumo.json`: cubo já processado e anonimizado, permitindo popular o banco (`etl/popular_banco.py`) mesmo sem o CSV bruto em `raw/`.

---

## 3. Regras de Cálculo e Privacidade (LGPD)

### Privacidade e Anonimização (LGPD)
* O ETL em `etl/processar_srag.py` lê o CSV em blocos (`chunksize=50000`) filtrando apenas as colunas necessárias para agregação (`SEM_NOT`, `SG_UF_NOT`, `NU_IDADE_N`, `TP_IDADE`, `CLASSI_FIN`, `EVOLUCAO` e as opcionais `PCR_VSR`, `AN_VSR`).
* Colunas pessoais, de data de nascimento, município ou unidade de saúde (`NU_NOTIFIC`, `DT_NASC`, `ID_MUNICIP`, `CO_MUN_NOT`, `NM_UN_INTE`, `TEM_CPF`) nunca são carregadas nem persistidas.
* Os dados armazenados no PostgreSQL (`registros_srag`) já são agregados por UF, agente etiológico, ano, semana epidemiológica e faixa etária; consultas da aplicação filtram `is_teste = FALSE`.

### Regras de Cálculo
* **Classificação etiológica (`_classificar_casos`):** `CLASSI_FIN = 5` → `COVID-19`; `CLASSI_FIN = 1` → `Influenza`; caso contrário, se `PCR_VSR = 1` ou `AN_VSR = 1` → `VSR`; demais → `Outros`.
* **Faixa etária (`_calcular_faixa_etaria`):** conversão de `NU_IDADE_N` + `TP_IDADE` (`1` = Dia, `2` = Mês, `3` = Ano até 130) para `0-4 anos`, `5-14 anos`, `15-29 anos`, `30-44 anos`, `45-59 anos`, `60+ anos` ou `Ignorado`.
* **Taxa de incidência por 100 mil habitantes:** `(total_casos / populacao_uf) * 100000` (arredondado em 2 casas decimais).
* **Taxa de letalidade (%):** `(total_obitos / total_casos) * 100` (arredondado em 2 casas decimais; `0.0` quando `total_casos = 0`).
* **Linha de base sazonal (`historico_sazonal`):** média móvel das semanas `sem - 1`, `sem` e `sem + 1` por UF, com `limiar_alerta = media_base + 1.5 * desvio_padrao_uf`.

---

## 4. Dicionário das Colunas Utilizadas (CSV OpenDataSUS)

| Coluna Real | Descrição | Valores / Códigos no Dicionário |
| :--- | :--- | :--- |
| `SEM_NOT` | Semana epidemiológica da notificação | Inteiro de `1` a `53` |
| `SG_UF_NOT` | Sigla da Unidade da Federação de notificação | Texto de 2 letras (ex.: `RJ`, `SP`, `MG`) |
| `NU_IDADE_N` | Valor numérico da idade do paciente | Número inteiro (interpretado junto com `TP_IDADE`) |
| `TP_IDADE` | Unidade de medida da idade | `1` = Dia, `2` = Mês, `3` = Ano |
| `CLASSI_FIN` | Classificação final do caso | `1` = Influenza, `2` = Outro vírus respiratório, `3` = Outro agente etiológico, `4` = Não especificado, `5` = COVID-19 |
| `PCR_VSR` | Resultado de RT-PCR para VSR (opcional) | `1` = Positivo |
| `AN_VSR` | Resultado de teste antigênico para VSR (opcional) | `1` = Positivo |
| `EVOLUCAO` | Desfecho / evolução clínica do caso | `1` = Cura, `2` = Óbito, `3` = Óbito por outras causas, `9` = Ignorado |

---

## 5. Amostra JSON da Resposta do IBGE

```json
[
  {
    "id": "9324",
    "variavel": "População residente estimada",
    "unidade": "Pessoas",
    "resultados": [
      {
        "classificacoes": [],
        "series": [
          {
            "localidade": {
              "id": "11",
              "nivel": { "id": "N3", "nome": "Unidade da Federação" },
              "nome": "Rondônia"
            },
            "serie": {
              "2024": "1746227",
              "2025": "1751950",
              "2026": "1757338"
            }
          }
        ]
      }
    ]
  }
]
```

---

## 6. Como Executar Localmente

1. Instale as dependências:
   ```powershell
   python -m pip install -r requirements.txt
   ```
2. Configure o arquivo `.env` na raiz com a string de conexão PostgreSQL:
   ```env
   DATABASE_URL=postgresql://usuario:senha@host:5432/banco?sslmode=require
   ```
3. *(Opcional)* Se houver um novo CSV bruto em `raw/`, gere o resumo agregado:
   ```powershell
   python etl/processar_srag.py
   ```
4. Crie/atualize as tabelas e carregue os dados no PostgreSQL:
   ```powershell
   python etl/popular_banco.py
   ```
5. Inicie a aplicação web (servidor Flask):
   ```powershell
   python app.py
   ```
   Acesse `http://127.0.0.1:5000` (e endpoints JSON em `/api/estados`, `/api/serie-semanal`, `/api/distribuicao`, `/api/dashboard` e `/api/health`).
6. Execute os testes automatizados:
   ```powershell
   python -m pytest
   ```

---

## 7. Esquema do Banco de Dados (PostgreSQL / Supabase)

O banco relacional possui 4 tabelas interligadas por chaves primárias (PK) e estrangeiras (FK), armazenando exclusivamente dados públicos e agregados:

1. **`estados`**
   - `uf` (VARCHAR(2), **PK**): Sigla da Unidade da Federação (ex.: `RJ`, `SP`).
   - `nome` (VARCHAR(100)): Nome completo do estado.
   - `populacao` (BIGINT): População residente estimada (IBGE).
   - `ano_referencia` (INTEGER): Ano de referência da estimativa populacional.
   - `fonte_coleta` (VARCHAR(255)): Identificação da fonte IBGE SIDRA.

2. **`agentes_etiologicos`**
   - `id` (SERIAL, **PK**): Identificador interno do agente.
   - `codigo_sus` (VARCHAR(20)): Código de referência no dicionário SIVEP-Gripe.
   - `nome_agente` (VARCHAR(50)): Nome padronizado (`COVID-19`, `Influenza`, `VSR`, `Outros`).

3. **`registros_srag`**
   - `id` (SERIAL, **PK**): Identificador único do registro agregado.
   - `uf` (VARCHAR(2), **FK → `estados.uf`**): Estado de notificação.
   - `agente_id` (INTEGER, **FK → `agentes_etiologicos.id`**): Agente etiológico classificado.
   - `ano` (INTEGER): Ano epidemiológico.
   - `semana_epidemiologica` (INTEGER): Semana epidemiológica (`1` a `53`).
   - `faixa_etaria` (VARCHAR(30)): Faixa etária agrupada (`0-4 anos` até `60+ anos` e `Ignorado`).
   - `total_casos` (INTEGER): Quantidade agregada de casos no recorte.
   - `total_obitos` (INTEGER): Quantidade agregada de óbitos no recorte.
   - `is_teste` (BOOLEAN): Sinalizador de dado fictício (`FALSE` para dados oficiais).
   - `data_coleta` (TIMESTAMP): Data/hora da carga dos dados.

4. **`historico_sazonal`**
   - `id` (SERIAL, **PK**): Identificador do registro histórico.
   - `uf` (VARCHAR(2), **FK → `estados.uf`**): Estado de referência.
   - `semana_epidemiologica` (INTEGER): Semana epidemiológica (`1` a `53`).
   - `media_3_anos` (NUMERIC): Média histórica de referência para a semana.
   - `limiar_alerta` (NUMERIC): Limite superior esperado (`media_base + 1.5 * desvio_padrao_uf`).

---

## 8. Limitações Conhecidas

- **Atraso de notificação (oportunidade dos dados):** As semanas epidemiológicas mais recentes sofrem atraso natural entre o atendimento hospitalar e a digitação no SIVEP-Gripe, podendo apresentar subnotificação temporária (sinalizada na interface como *Incompleta*).
- **Recorte exclusivamente estadual (UF):** Por conformidade com a LGPD e prevenção de reidentificação em municípios pequenos com casos raros, o painel não exibe dados municipais ou individuais.
- **Limiar sazonal agregado:** A linha de base na tabela `historico_sazonal` calcula o comportamento total de SRAG por UF; ao filtrar por um agente etiológico isolado, a comparação direta com o limiar geral é desativada na interface.
- **Hibernação em hospedagem gratuita:** No plano gratuito do Render, a primeira requisição após 15 minutos de inatividade pode levar cerca de 30 a 50 segundos para reativar o contêiner.

---

## 9. Registro de Uso de IA (Prompts e Correções)

O desenvolvimento seguiu a divisão incremental em fatias com revisão manual, testes unitários (`pytest`) e controle de versão no GitHub:

- **Prompt 1 — ETL em blocos e conformidade LGPD:**
  > *"Analise o cabeçalho do CSV de SRAG em `raw/` e o JSON do IBGE. Crie um script Python `etl/processar_srag.py` usando `pandas` com `chunksize=50000` filtrando apenas semana epidemiológica, UF, idade/faixa etária, classificação final e evolução, descartando dados pessoais e salvando em `data/srag_resumo.json`, além de testes unitários."*
  - **O que precisou corrigir:** Ajuste no mapeamento de idades em dias e meses (`TP_IDADE = 1` ou `2`) para caírem corretamente na faixa `0-4 anos`, além da inclusão de `PCR_VSR` e `AN_VSR` para identificar casos de Vírus Sincicial Respiratório.

- **Prompt 2 — Modelagem PostgreSQL (Supabase) e carga:**
  > *"Crie o esquema PostgreSQL com 4 tabelas relacionadas (`estados`, `agentes_etiologicos`, `registros_srag`, `historico_sazonal`) usando `DATABASE_URL` e o script `etl/popular_banco.py` para carregar `data/srag_resumo.json` e `populacao_ibge.json` com `is_teste = false`."*
  - **O que precisou corrigir:** Adaptação da leitura do JSON do IBGE para percorrer o objeto `"serie"` multi-ano (`2024`, `2025`, `2026`) em vez de fixar apenas um ano.

- **Prompt 3 — Interface Web, Gráficos Chart.js, Filtro de Ano e Orientação:**
  > *"Atualize `app.py` e `templates/index.html` para suportar filtro por ano, exibir gráficos em Chart.js (linha semanal e barras por agente/faixa etária), adicionar aba de Orientação (grupos de risco e vacinas) e exibir data de coleta e modo de contingência no rodapé."*
  - **O que precisou corrigir:** Correção de seletor CSS no reset de `box-sizing`, ocultação dos links de endpoints JSON em um `<details>` técnico no rodapé para limpar a barra de filtros e sinalização visual da última semana epidemiológica como sujeita a atraso de notificação.
