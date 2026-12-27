# Registro de backups

## Backup do commit 28ae5f5
- Data do registro: 2026-12-26 21:40
- Original: F:\backup_robo_28ae5f5.bundle
- Copia: C:\Users\Micro\Documents\backup_robo_28ae5f5.bundle
- SHA256: BB4FD153D80A1D4AAA5CA2DDC1E41682514EE424009C1EF91581FA926808E796
- Copia identica: True
- Contem: commits, branches, tags e stash
- NAO contem: .env, alteracoes sem commit e arquivos nao rastreados
- Restaurar: git clone "F:\backup_robo_28ae5f5.bundle" "F:\robo_restaurado"


## Backup de arquivos modificados e nao rastreados pre-E14
- Data do registro: 2026-12-27
- Pasta de backup: `F:\backup_docs_pre_e14_20261227\` (caminhos relativos preservados)
- Arquivos e SHA-256 (todos `match=True`):
  - `ESTRUTURA_SISTEMA_COMPLETO.md`: `7EF7A1D89FDCF9D1076697841F982F0E1AD6C7F237DF5A00A0091C032547E7B6`
  - `ESTRUTURA_PASTAS.md`: `C134D765F7E1BCF11DEC7D0D4FA2CBB154CC564AA05A6DD9921031F11DDB2C0C`
  - `Regras/Relatorio_Tecnico_Evolucao_Quantitativa_Binance_Futures.docx`: `10F1CB4B3680F157769654FAA4691809C2E04BF7357122D86F29325EB98BD05F`
  - `Regras/economia de tokens .docx`: `462B8A2792B6CDB4FEDE173E359FDACEE436859FC21A036405B3F28E5D1735B4`
  - `desktop.ini`: `A64B3C7471EDE37A747112F925152C83A2D89706C82F88ACCD9FB5DAFBC7C67B`
  - `docs/BACKLOG_AUDITORIA.md`: `4A551F862AA535D447225AE234F7A18BD34FAD93CF05B6F25E4C3A457D7F3056`
  - `docs/BACKUPS.md`: `C957E2AF918CA7F80A01859E84A201EC6FC0DB52864BE64FD47D363DA78F1249`
  - `docs/CONTROLE_ETAPAS.md`: `AB933440CB24428F413A3DB737CF71606D1C0BD59D259940DBD8BD9F151F1A15`
  - `docs/ROTEIRO_IMPLANTACAO.md`: `73EEB9C2441E3CB11319650AA742865FFB2DCDF2536282F448C1169F8CFF3521`
- Branch criada apos backup: `feat/e14-isolamento-futures` (a partir de `main` `28ae5f5`, sem descartar nem stashear alteracoes locais)

## Temp removida: `F:\TEMP_TESTES_E14_nao_editar\`

- **Conteúdo antes da remoção:** apenas as pastas temporárias `antes` (`28ae5f5`, `1201` arquivos) e `depois` (`HEAD`, `1209` arquivos), criadas via `git archive` para a comparação offline da E14.3.
- **Status:** removida após conclusão da comparação offline (SHA-256 de `dados/trading_bot.db` confirmado inalterado antes e depois: `774D55C5A3D31FEE795D3B8536D7234179D9A6657BFF479DB575D9181E64D728`).
