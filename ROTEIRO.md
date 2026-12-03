# Roteiro do projeto ecommerce-lakehouse

Marque [x] ao terminar cada módulo.

- [x] **Módulo 0: Ambiente e repositório**
  Preparar a "oficina": Git, GitHub, estrutura de pastas e proteção dos segredos.
  - [x] Git e GitHub configurados
  - [x] Estrutura de pastas criada
  - [x] Revisar o `.gitignore`
  - [x] Criar o `.env.example`

- [x] **Módulo 1: Subir os bancos no Docker**
  Ligar o PostgreSQL, o MySQL e o MongoDB na minha máquina, sem instalar nada direto no Windows.

- [x] **Módulo 2: Carregar os dados do Olist nos bancos**
  Colocar os dados reais de e-commerce do Olist nos bancos, simulando os sistemas de uma loja.

- [x] **Módulo 3: Explorar os dados no Jupyter com Pandas**
  Conhecer os dados antes de mexer neles: tabelas, colunas, problemas e curiosidades.

- [x] **Módulo 4: Extrair dos bancos e salvar no S3 (Data Lake)**
  Copiar os dados dos bancos para o S3, o "depósito central" na nuvem.

- [x] **Módulo 5: Orquestrar com Airflow**
  Automatizar o pipeline para que as etapas rodem sozinhas, na ordem e no horário certos.

- [ ] **Módulo 6: Lakehouse no Databricks (Bronze, Silver, Gold)**
  Transformar os dados com PySpark em três camadas: bruto, limpo e pronto para o negócio.

- [ ] **Módulo 7: Qualidade de dados e histórico (SCD2)**
  Verificar se os dados estão corretos e guardar o histórico das mudanças, como o endereço antigo de um cliente.

- [ ] **Módulo 8: Dashboards no Databricks e Power BI**
  Transformar os dados da camada Gold em gráficos que respondem perguntas do negócio.

- [ ] **Módulo 9: CI/CD, testes e README de portfólio**
  Testar o código automaticamente e apresentar o projeto de forma profissional no GitHub.
