###############################################################################
# Trial run for consolidated canonical processing on KBR staging data.
#
# Reads canonical issues/pages from 111-canonical-staging and langident/OCRQA
# enrichments (v2-0-3) from 114-canonical-processed-staging, and writes
# consolidated canonical output to 117-canonical-consolidated-staging.
#
# Usage:
#   make collection \
#     CFG=configs/config_consolidatedcanonical_v2026-12-16_kbr-staging.mk
#   make -n newspaper \
#     CFG=configs/config_consolidatedcanonical_v2026-12-16_kbr-staging.mk \
#     NEWSPAPER=KBR/<TITLE>
###############################################################################

USE_CANONICAL ?= 1
NEWSPAPER_HAS_PROVIDER ?= 1
NEWSPAPER_FNMATCH ?= KBR/*

SE_HOST_URL ?= https://os.zhdk.cloud.switch.ch/

S3_BUCKET_CANONICAL ?= 111-canonical-staging
S3_PREFIX_NEWSPAPERS_TO_PROCESS_BUCKET ?= $(S3_BUCKET_CANONICAL)
S3_BUCKET_LANGIDENT_STAGE1 ?= 114-canonical-processed-staging
S3_BUCKET_LANGIDENT ?= 114-canonical-processed-staging
S3_BUCKET_LANGIDENT_ENRICHMENT ?= $(S3_BUCKET_LANGIDENT)
S3_BUCKET_CONSOLIDATEDCANONICAL ?= 117-canonical-consolidated-staging

LANGIDENT_ENRICHMENT_RUN_ID ?= langident-lid-ensemble_multilingual_v2-0-3
RUN_ID_LANGIDENT ?= $(LANGIDENT_ENRICHMENT_RUN_ID)
RUN_VERSION_CONSOLIDATEDCANONICAL ?= v2026-12-16_test

COLLECTION_JOBS ?= 2
NEWSPAPER_JOBS ?= 4

CONSOLIDATEDCANONICAL_VALIDATE_OPTION ?= --validate
LOGGING_LEVEL ?= INFO
