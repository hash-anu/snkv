/* SPDX-License-Identifier: Apache-2.0 */
/* Copyright 2025 SNKV Contributors */
/*
**
** Key-Value Store Implementation - Column Families
** Built on top of SQLite v3.51.200 btree implementation
**
** This implementation provides a robust key-value store
** with column family support, proper error handling, logging, safety checks,
** and thread-safety via mutexes.
**
** Storage model:
**   User data tables use BTREE_BLOBKEY.  Each entry is stored as a
**   single blob in the btree:
**     [key_len (4 bytes BE)] [key_bytes] [value_bytes]
**   A custom comparison function (sqlite3VdbeRecordCompare in btree.c)
**   compares only the key portion, so entries are kept in lexicographic
**   key order.  This enables O(log n) point lookups, efficient prefix
**   search via cursor seek, and sorted iteration.
**
**   The internal CF metadata table remains BTREE_INTKEY with FNV-1a
**   hash as rowid (only used for column family name → root page mapping).
*/

#include "kvstore.h"
#include "pager.h"

/*
** Mutex guards for pKV->pMutex, the handle's recursive mutex.  It is
** created for every handle, so all API calls on one KVStore* handle are
** serialised.  pMutex is NULL only while a handle is being opened, or when
** mutexes are switched off (SQLITE_CONFIG_SINGLETHREAD).
**
** Locking model: ONE lock per handle (no per-CF locks).  Column families
** share the handle's B-tree, pager and transaction, so a CF lock would
** protect nothing extra and would add a second lock order.  The vector store
** takes its own mutex first, then this one; nothing takes them the other
** way round.  An explicit write transaction (kvstore_begin with wrflag=1)
** keeps this mutex held until kvstore_commit / kvstore_rollback, so other
** threads sharing the handle wait instead of joining that transaction.
*/
#define KV_ENTER(p) do { if((p)->pMutex) sqlite3_mutex_enter((p)->pMutex); } while(0)
#define KV_LEAVE(p) do { if((p)->pMutex) sqlite3_mutex_leave((p)->pMutex); } while(0)

/* =========================================================================
** Encryption layer — inlined from kvstore_enc.c
** ========================================================================= */

#include "monocypher/monocypher.h"
#include <stdint.h>

/* Argon2id KDF parameters stored in the auth CF */
#define SNKV_ENC_SALT_LEN     16
#define SNKV_ENC_KEY_LEN      32
#define SNKV_ENC_NONCE_LEN    24
#define SNKV_ENC_MAC_LEN      16
#define SNKV_ENC_OVERHEAD     40   /* NONCE_LEN + MAC_LEN */

/*
** Argon2id cost for NEW keys (kvstore_open_encrypted on a new or plain store,
** kvstore_reencrypt).  M_COST is in KiB blocks: the derivation needs that
** much RAM at once.  The default (64 MiB) suits desktops and servers; on a
** small device build with e.g. -DSNKV_ENC_M_COST=256u (256 KiB).  The cost
** is stored in each file, so stores made with any setting open everywhere
** the RAM allows.
**
** Costs READ FROM A FILE are checked against the MAX values below before
** use: a crafted or corrupt file must not be able to request an allocation
** that overflows size_t (32-bit targets) or hang the device.
*/
#ifndef SNKV_ENC_M_COST
# define SNKV_ENC_M_COST   65536u   /* 64 MiB */
#endif
#ifndef SNKV_ENC_T_COST
# define SNKV_ENC_T_COST       3u
#endif
#ifndef SNKV_ENC_M_COST_MAX
# define SNKV_ENC_M_COST_MAX (1u << 20)   /* 1 GiB */
#endif
#ifndef SNKV_ENC_T_COST_MAX
# define SNKV_ENC_T_COST_MAX     64u
#endif

#define SNKV_AUTH_CF_NAME    "__snkv_auth__"
#define SNKV_AUTH_VERIFY     "SNKV_AUTH_V1"
#define SNKV_AUTH_VERIFY_LEN 12
#define SNKV_AUTH_KEY_SALT   "salt"
#define SNKV_AUTH_KEY_PARAMS "params"
#define SNKV_AUTH_KEY_VERIFY "verify"

/* RNG — used only for per-value nonce generation.
** sqlite3_randomness() is seeded from OS entropy and works on all platforms. */
static int platformRandBytes(uint8_t *buf, size_t len){
  sqlite3_randomness((int)len, buf);
  return 0;
}

static void kvstoreEncWipe(void *p, size_t n){
  crypto_wipe(p, n);
}

/*
** Derive the 32-byte key.  Returns KVSTORE_OK, KVSTORE_CORRUPT if the cost
** parameters are out of range (they may come from the file), or
** KVSTORE_NOMEM.  The work area comes from the SQLite allocator, so it is
** counted by SQLITE_CONFIG_MALLOC hooks and fails cleanly under a heap limit.
*/
static int kvstoreEncDeriveKey(
  uint8_t        aKey[SNKV_ENC_KEY_LEN],
  const void    *pPassword, int nPassword,
  const uint8_t  aSalt[SNKV_ENC_SALT_LEN],
  uint32_t       mCost,
  uint32_t       tCost
){
  /* Argon2 needs at least 8 blocks per lane (1 lane here). */
  if( mCost < 8 || mCost > SNKV_ENC_M_COST_MAX ) return KVSTORE_CORRUPT;
  if( tCost < 1 || tCost > SNKV_ENC_T_COST_MAX ) return KVSTORE_CORRUPT;
  if( (sqlite3_uint64)mCost * 1024 > (sqlite3_uint64)(size_t)-1 ) return KVSTORE_NOMEM;
  size_t workSize = (size_t)mCost * 1024;
  void  *pWork    = sqlite3_malloc64((sqlite3_uint64)workSize);
  if( !pWork ) return KVSTORE_NOMEM;

  crypto_argon2_config cfg;
  cfg.algorithm  = CRYPTO_ARGON2_ID;
  cfg.nb_blocks  = mCost;
  cfg.nb_passes  = tCost;
  cfg.nb_lanes   = 1;

  crypto_argon2_inputs inp;
  inp.pass      = (const uint8_t *)pPassword;
  inp.pass_size = (uint32_t)nPassword;
  inp.salt      = aSalt;
  inp.salt_size = SNKV_ENC_SALT_LEN;

  crypto_argon2(aKey, SNKV_ENC_KEY_LEN, pWork, cfg, inp, crypto_argon2_no_extras);

  crypto_wipe(pWork, workSize);
  sqlite3_free(pWork);
  return KVSTORE_OK;
}

static int kvstoreEncEncrypt(
  uint8_t       *pOut,
  const uint8_t  aKey[SNKV_ENC_KEY_LEN],
  const uint8_t *pPlain, int nPlain
){
  uint8_t *pNonce  = pOut;
  if( platformRandBytes(pNonce, SNKV_ENC_NONCE_LEN) != 0 ) return -1;
  uint8_t *pCipher = pOut + SNKV_ENC_NONCE_LEN;
  uint8_t *pMac    = pCipher + nPlain;
  crypto_aead_lock(pCipher, pMac, aKey, pNonce,
                   NULL, 0, pPlain, (size_t)nPlain);
  return 0;
}

/*
** Decrypt in place.  pBuf holds [nonce][ciphertext][mac], nEnc bytes.  On
** success the plaintext is moved to the front of pBuf and its length is
** returned; on failure (too short, wrong key, tampered) -1 is returned.
** No second buffer is needed, so reading a value costs one copy of it, not
** two.  Monocypher verifies the MAC before decrypting, and its ChaCha20
** reads each word before writing the same offset, so plain_text ==
** cipher_text is allowed (the same-buffer case its manual permits).
*/
static int kvstoreEncDecryptInPlace(
  uint8_t       *pBuf,
  const uint8_t  aKey[SNKV_ENC_KEY_LEN],
  int            nEnc
){
  if( nEnc < SNKV_ENC_OVERHEAD ) return -1;
  uint8_t *pCipher = pBuf + SNKV_ENC_NONCE_LEN;
  int      nPlain  = nEnc - SNKV_ENC_OVERHEAD;
  if( crypto_aead_unlock(pCipher, pBuf + (nEnc - SNKV_ENC_MAC_LEN), aKey,
                         pBuf, NULL, 0, pCipher, (size_t)nPlain) != 0 ){
    return -1;
  }
  memmove(pBuf, pCipher, (size_t)nPlain);
  return nPlain;
}

/* =========================================================================
** End of encryption layer
** ========================================================================= */
#include <string.h>
#include <assert.h>
#include <stdio.h>
#include <limits.h>

/*
** Compile-time configuration
*/
#ifndef KVSTORE_MAX_KEY_SIZE
# define KVSTORE_MAX_KEY_SIZE   (64 * 1024)  /* 64KB max key size */
#endif

#ifndef KVSTORE_MAX_VALUE_SIZE
# define KVSTORE_MAX_VALUE_SIZE (10 * 1024 * 1024)  /* 10MB max value size */
#endif

#ifndef KVSTORE_DEFAULT_CACHE_SIZE
# define KVSTORE_DEFAULT_CACHE_SIZE 2000  /* 2000 pages default cache */
#endif

#ifndef KVSTORE_MAX_CF_NAME
# define KVSTORE_MAX_CF_NAME 255  /* Maximum column family name length */
#endif

/* (collision probes removed — BLOBKEY storage uses direct key comparison) */

/*
** Column family metadata stored in meta table
** Meta layout:
**   meta[1] = Default CF table root (backward compatibility)
**   meta[2] = Number of column families
**   meta[3] = CF metadata table root
*/
#define META_DEFAULT_CF_ROOT  1
#define META_CF_COUNT         2
#define META_CF_METADATA_ROOT 3

/*
** Default column family name
*/
#define DEFAULT_CF_NAME "default"

/*
** Per-CF TTL index CF name prefixes.
** Names starting with "__" are reserved; user-facing APIs reject them.
*/
#define SNKV_TTL_KEY_PREFIX  "__snkv_ttl_k__"
#define SNKV_TTL_EXP_PREFIX  "__snkv_ttl_e__"
#define SNKV_TTL_NAME_BUFLEN 270  /* 14 + 255 (max CF name) + 1 NUL */

/* ======================================================================
** BLOBKEY encoding helpers.
**
** Every BLOBKEY cell stores its data as a single blob:
**     [key_len  4 bytes, big-endian] [key_bytes ...] [value_bytes ...]
**
** The btree comparison function (sqlite3VdbeRecordCompare in btree.c)
** compares only the key portion, so entries are ordered lexicographically
** by key.  Two entries with the same key compare as equal; BtreeInsert
** will overwrite the old cell automatically (upsert).
** ====================================================================== */
/*
** Encode [key_len (4 bytes BE)][key_bytes][value_bytes] into *ppOut.
**
** If the total fits within the caller-supplied stack buffer (pStack, nStack),
** *ppOut is set to pStack — no heap allocation occurs.  Otherwise a heap
** buffer is allocated and *ppOut is set to that buffer.
**
** Returns the total encoded length on success, or -1 on OOM.
** Caller must call sqlite3_free(*ppOut) only when *ppOut != pStack.
*/
static int kvstoreEncodeBlob(
  const void *pKey, int nKey,
  const void *pVal, int nVal,
  unsigned char *pStack, int nStack,
  unsigned char **ppOut
){
  int nTotal = 4 + nKey + nVal;
  unsigned char *pOut;
  if( nTotal <= nStack ){
    pOut = pStack;
  }else{
    pOut = (unsigned char *)sqlite3Malloc(nTotal);
    if( pOut == 0 ){ *ppOut = 0; return -1; }
  }
  pOut[0] = (unsigned char)((nKey >> 24) & 0xFF);
  pOut[1] = (unsigned char)((nKey >> 16) & 0xFF);
  pOut[2] = (unsigned char)((nKey >>  8) & 0xFF);
  pOut[3] = (unsigned char)( nKey        & 0xFF);
  memcpy(pOut + 4, pKey, nKey);
  if( nVal > 0 && pVal ){
    memcpy(pOut + 4 + nKey, pVal, nVal);
  }
  *ppOut = pOut;
  return nTotal;
}

/*
** Like kvstoreEncodeBlob, but if aEncKey is non-NULL the value is encrypted
** straight into the blob ([nonce][ciphertext][mac] after the key).  An
** encrypted put then holds one copy of the value (the blob) instead of two
** (a ciphertext buffer plus the blob it is copied into).
** Returns the blob size, -1 if out of memory, or -2 if the value is too
** large or encryption failed.
*/
static int kvstoreEncodeBlobEnc(
  const void *pKey, int nKey,
  const void *pVal, int nVal,
  const uint8_t *aEncKey,
  unsigned char *pStack, int nStack,
  unsigned char **ppOut
){
  *ppOut = 0;
  if( !aEncKey ){
    return kvstoreEncodeBlob(pKey, nKey, pVal, nVal, pStack, nStack, ppOut);
  }
  if( nVal > INT_MAX - SNKV_ENC_OVERHEAD - 4 - nKey ) return -2;
  int nTotal = 4 + nKey + nVal + SNKV_ENC_OVERHEAD;
  unsigned char *pOut = nTotal <= nStack ? pStack
                                         : (unsigned char *)sqlite3Malloc(nTotal);
  if( pOut == 0 ) return -1;
  pOut[0] = (unsigned char)((nKey >> 24) & 0xFF);
  pOut[1] = (unsigned char)((nKey >> 16) & 0xFF);
  pOut[2] = (unsigned char)((nKey >>  8) & 0xFF);
  pOut[3] = (unsigned char)( nKey        & 0xFF);
  memcpy(pOut + 4, pKey, nKey);
  if( kvstoreEncEncrypt(pOut + 4 + nKey, aEncKey, (const uint8_t *)pVal, nVal) != 0 ){
    if( pOut != pStack ) sqlite3_free(pOut);
    return -2;
  }
  *ppOut = pOut;
  return nTotal;
}

/* Grow a scratch buffer to at least nNeed bytes (never shrinks).  Returns
** KVSTORE_OK, KVSTORE_ERROR above INT_MAX, or SQLITE_NOMEM (the old buffer
** stays valid). */
static int kvstoreGrowBuf(unsigned char **pp, int *pnAlloc, i64 nNeed){
  if( nNeed <= *pnAlloc ) return KVSTORE_OK;
  if( nNeed > INT_MAX ) return KVSTORE_ERROR;
  unsigned char *p = (unsigned char*)sqlite3_realloc64(*pp, (u64)nNeed);
  if( !p ) return SQLITE_NOMEM;
  *pp = p; *pnAlloc = (int)nNeed;
  return KVSTORE_OK;
}

/* Size of the entry under a valid cursor, or 0 if the stored size is larger
** than the whole file (only possible in a damaged file).  Callers size
** buffers from this, so a bad header must not ask for gigabytes; every
** caller already treats a size below 4 as corrupt or skips the entry.
** SQLite's SQL layer makes the same check (sqlite3BtreeMaxRecordSize). */
static u32 kvstorePayloadSize(BtCursor *pCur){
  u32 n = sqlite3BtreePayloadSize(pCur);
  return (i64)n > sqlite3BtreeMaxRecordSize(pCur) ? 0 : n;
}


/* ======================================================================
** Internal cursor helpers – wraps the new callerallocs cursor model
** ====================================================================== */
static BtCursor *kvstoreAllocCursor(void){
  int n = sqlite3BtreeCursorSize();
  BtCursor *p = (BtCursor*)sqlite3MallocZero(n);
  if( p ) sqlite3BtreeCursorZero(p);
  return p;
}

static void kvstoreFreeCursor(BtCursor *pCur){
  if( pCur ){
    sqlite3BtreeCloseCursor(pCur);
    sqlite3_free(pCur);
  }
}

/* ======================================================================
** Current time in milliseconds since the Unix epoch.
** Uses sqlite3OsCurrentTimeInt64 via the default VFS so that the same
** time source is used on all platforms (POSIX, Windows, custom VFS).
** sqlite3OsCurrentTimeInt64 returns milliseconds since the Julian epoch;
** subtract the Julian-to-Unix offset (2440587.5 days * 86400000 ms/day).
** ====================================================================== */
int64_t kvstore_now_ms(void){
  sqlite3_int64 iNow = 0;
  sqlite3_vfs *pVfs = sqlite3_vfs_find(0);
  if( pVfs ){
    sqlite3OsCurrentTimeInt64(pVfs, &iNow);
  }
  return (int64_t)(iNow - 210866760000000LL);
}

/* ======================================================================
** Big-endian 64-bit encode/decode helpers for TTL timestamps.
** ====================================================================== */
static void kvstoreEncodeBE64(unsigned char buf[8], int64_t v){
  buf[0] = (unsigned char)((v >> 56) & 0xFF);
  buf[1] = (unsigned char)((v >> 48) & 0xFF);
  buf[2] = (unsigned char)((v >> 40) & 0xFF);
  buf[3] = (unsigned char)((v >> 32) & 0xFF);
  buf[4] = (unsigned char)((v >> 24) & 0xFF);
  buf[5] = (unsigned char)((v >> 16) & 0xFF);
  buf[6] = (unsigned char)((v >>  8) & 0xFF);
  buf[7] = (unsigned char)( v        & 0xFF);
}

/* Decode as unsigned: shifting a byte >= 0x80 into the sign bit of an
** int64_t is undefined behaviour (a damaged TTL timestamp can hold one). */
static int64_t kvstoreDecodeBE64(const unsigned char buf[8]){
  return (int64_t)(((uint64_t)buf[0] << 56) | ((uint64_t)buf[1] << 48) |
                   ((uint64_t)buf[2] << 40) | ((uint64_t)buf[3] << 32) |
                   ((uint64_t)buf[4] << 24) | ((uint64_t)buf[5] << 16) |
                   ((uint64_t)buf[6] <<  8) |  (uint64_t)buf[7]);
}

/*
** Column Family structure
*/
struct KVColumnFamily {
  KVStore *pKV;      /* Parent store */
  char *zName;       /* Column family name */
  int iTable;        /* Root page of this CF's btree */
  int refCount;      /* Reference count */
  BtCursor *pReadCur;     /* Cached read-only cursor; NULL = not open yet */
  int hasTtl;                   /* 1 if TTL index CFs are open for this CF */
  int nTtlActive;               /* number of keys currently in pTtlKeyCF (0 = no active TTL keys) */
  int ttlStale;                 /* 1 = nTtlActive may be too low (a rollback or failed
                                ** commit undid deletes it already counted); recount
                                ** before trusting 0 — see kvstoreTtlActive() */
  KVColumnFamily *pTtlKeyCF;    /* __snkv_ttl_k__<name>; NULL until first TTL use */
  KVColumnFamily *pTtlExpiryCF; /* __snkv_ttl_e__<name>; NULL until first TTL use */
  int ttlNewInTxn;              /* 1 = the current write transaction created the TTL
                                ** index CFs: dropped from the handle if it rolls
                                ** back — see kvstoreUndoTtlCreate() */
};

/*
** KVStore structure - represents an open key-value store
*/
struct KVStore {
  Btree *pBt;        /* Underlying btree handle */
  sqlite3 *db;       /* Database connection (required by btree) */
  KeyInfo *pKeyInfo; /* Shared KeyInfo for BLOBKEY cursor comparisons */
  int iMetaTable;    /* Root page of CF metadata table */
  int inTrans;       /* Transaction state: 0=none, 1=read, 2=write */
  int isCorrupted;   /* Set if database corruption is detected */
  char zErrMsg[256]; /* Last error message (fixed buffer — never freed/realloc'd,
                     ** so kvstore_errmsg() never returns a dangling pointer) */

  /* Thread safety */
  sqlite3_mutex *pMutex;  /* Recursive mutex protecting store operations (SQLITE_MUTEX_RECURSIVE) */
  int txnHeld;            /* 1 while a kvstore_begin(write) keeps pMutex held
                          ** until kvstore_commit / kvstore_rollback */
  int closing;            /* Set to 1 when kvstore_close() is in progress */

  /* WAL auto-checkpoint */
  int walAutoCkptPages;   /* Checkpoint when the WAL holds >= N pages (0 = off) */

  /* Column families */
  KVColumnFamily *pDefaultCF;  /* Default column family */
  KVColumnFamily **apCF;       /* Array of open column families */
  int nCF;                     /* Number of open column families */
  int nCFAlloc;                /* Allocated size of apCF array */

  /* Root-page moves applied to open handles during the current write
  ** transaction (a drop moves the highest table into the freed slot).
  ** Rolled back together with the transaction; see kvstoreRetargetCF. */
  struct KVRootMove { KVColumnFamily *pCF; int iOld; } *aRootUndo;
  int nRootUndo;               /* Entries in aRootUndo */
  int nRootUndoAlloc;          /* Allocated size of aRootUndo */

  /* Encryption */
  uint8_t aEncKey[32]; /* Derived 256-bit key; zeroed when not encrypted */
  int     bEncrypted;  /* 1 = store is encrypted, 0 = plaintext */

  /* Statistics */
  struct {
    u64 nPuts;         /* Number of put operations */
    u64 nGets;         /* Number of get operations */
    u64 nDeletes;      /* Number of delete operations */
    u64 nIterations;   /* Number of iterations */
    u64 nErrors;       /* Number of errors encountered */
    u64 nBytesRead;    /* Total value bytes returned by gets */
    u64 nBytesWritten; /* Total (key+value) bytes written by puts */
    u64 nWalCommits;   /* Write transactions committed */
    u64 nCheckpoints;  /* WAL checkpoints performed */
    u64 nTtlExpired;   /* Keys lazily expired on get/exists */
    u64 nTtlPurged;    /* Keys removed by purge_expired */
  } stats;

  /* Open iterators — linked list so kvstore_close() can force-close any
  ** cursors the caller left dangling, preventing a use-after-free crash. */
  KVIterator *pIterList;
};

/*
** Decode a 4-byte big-endian length or root page number from a stored
** record.  Read as unsigned: shifting a byte >= 0x80 left by 24 in an int
** is undefined behaviour.  A value that does not fit in an int (only a
** damaged file holds one) comes back as -1, so a caller's "< 0" check
** rejects it instead of using a negative length as an offset or size.
*/
static int kvstoreGetLen(const unsigned char *p){
  u32 v = ((u32)p[0]<<24) | ((u32)p[1]<<16) | ((u32)p[2]<<8) | (u32)p[3];
  return v > 0x7FFFFFFFu ? -1 : (int)v;
}

/*
** nTtlActive is an in-memory count that does not follow transactions: when a
** write transaction is rolled back (or its commit fails), deletes it already
** subtracted are undone on disk but not in the count.  A count that is too
** low is dangerous — at 0, get/exists skip the TTL check and return expired
** keys as live — so after a rollback or failed commit every CF is marked
** stale and kvstoreTtlActive() recounts it before trusting a 0.
** Caller must hold pKV->pMutex.
*/
static void kvstoreMarkTtlStale(KVStore *pKV){
  int i;
  if( pKV->pDefaultCF ) pKV->pDefaultCF->ttlStale = 1;
  for( i = 0; i < pKV->nCF; i++ ){
    if( pKV->apCF[i] ) pKV->apCF[i]->ttlStale = 1;
  }
}

/*
** Undo the root-page moves applied to open handles in this transaction
** (newest first), so every handle points at its pre-transaction root again.
** Called whenever the write transaction is rolled back.
*/
static void kvstoreUndoRootMoves(KVStore *pKV){
  while( pKV->nRootUndo > 0 ){
    struct KVRootMove *m = &pKV->aRootUndo[--pKV->nRootUndo];
    if( m->pCF->pReadCur ){
      kvstoreFreeCursor(m->pCF->pReadCur);
      m->pCF->pReadCur = NULL;
    }
    m->pCF->iTable = m->iOld;
  }
}

/*
** The first TTL write to a CF creates its TTL index CFs inside the write
** transaction (kvstoreGetOrCreateTtlCFs).  If that transaction rolls back,
** the tables vanish from the file, so drop them from the handle too; the
** next TTL write creates them again.  Without this the handle kept the
** vanished root pages and every TTL call on it (put_ttl, get_ttl,
** purge_expired, cf_clear) failed with KVSTORE_CORRUPT until reopened.
** Only CFs created in this transaction are dropped: pre-existing ones may
** hold TTL entries, and a handle without them skips lazy expiry.
*/
static void kvstoreFreeCFStruct(KVColumnFamily*);
static void kvstoreUndoTtlCreate(KVColumnFamily *pCF){
  if( !pCF || !pCF->ttlNewInTxn ) return;
  pCF->ttlNewInTxn = 0;
  if( pCF->pTtlKeyCF ) kvstoreFreeCFStruct(pCF->pTtlKeyCF);
  if( pCF->pTtlExpiryCF ) kvstoreFreeCFStruct(pCF->pTtlExpiryCF);
  pCF->pTtlKeyCF = NULL;
  pCF->pTtlExpiryCF = NULL;
  pCF->hasTtl = 0;
  pCF->nTtlActive = 0;
}

/* Rollback / commit: TTL index CFs created in the transaction go away / stay. */
static void kvstoreTtlCreateEnd(KVStore *pKV, int rolledBack){
  int i;
  if( rolledBack ){
    kvstoreUndoTtlCreate(pKV->pDefaultCF);
    for( i = 0; i < pKV->nCF; i++ ) kvstoreUndoTtlCreate(pKV->apCF[i]);
  }else{
    if( pKV->pDefaultCF ) pKV->pDefaultCF->ttlNewInTxn = 0;
    for( i = 0; i < pKV->nCF; i++ ){
      if( pKV->apCF[i] ) pKV->apCF[i]->ttlNewInTxn = 0;
    }
  }
}

/* sqlite3BtreeRollback() + mark TTL counts stale + undo root moves and TTL
** index CFs created in the transaction. */
static int kvstoreBtreeRollback(KVStore *pKV){
  kvstoreMarkTtlStale(pKV);
  kvstoreUndoRootMoves(pKV);
  kvstoreTtlCreateEnd(pKV, 1);
  return sqlite3BtreeRollback(pKV->pBt, SQLITE_OK, 0);
}

/*
** Commit a transaction this module opened itself.  A failed commit (e.g.
** SQLITE_BUSY getting the exclusive lock, or an I/O error) leaves the btree
** inside its write transaction; callers then set inTrans = 0, so the half-
** applied changes would be committed by the next unrelated commit.  Roll
** back instead, so a failed internal commit always means "nothing written".
** kvstore_commit() uses sqlite3BtreeCommit directly: there the caller owns
** the transaction and may retry or roll back.
*/
static int kvstoreBtreeCommit(KVStore *pKV){
  int rc = sqlite3BtreeCommit(pKV->pBt);
  if( rc != SQLITE_OK ){
    kvstoreBtreeRollback(pKV);
  }else{
    pKV->nRootUndo = 0;                 /* the moves are now permanent */
    kvstoreTtlCreateEnd(pKV, 0);        /* and so are new TTL index CFs */
  }
  return rc;
}

/*
** Iterator structure for traversing the store
*/
struct KVIterator {
  KVColumnFamily *pCF;  /* Column family being iterated */
  BtCursor *pCur;    /* Btree cursor */
  int eof;           /* End-of-file flag */
  int ownsTrans;     /* 1 if iterator started its own transaction */
  void *pKeyBuf;     /* Buffer for current key */
  int nKeyBuf;       /* Size of key buffer */
  void *pValBuf;     /* Buffer for current value */
  int nValBuf;       /* Size of value buffer */
  int keyReady;      /* 1: pKeyBuf holds the current row's key (nCurKey bytes) */
  int nCurKey;
  int valReady;      /* 1: pValBuf holds the current row's value (nCurVal bytes) */
  int nCurVal;
  int isValid;       /* Iterator validity flag */
  void *pPrefix;     /* Prefix filter (NULL = no filter) */
  int nPrefix;       /* Length of prefix */
  int reverse;       /* 1 = reverse (BtreeLast/BtreePrevious); 0 = forward */
  KVIterator *pNext; /* Next in owning store's open-iterator list */
};

/*
** Return the cached read cursor for a column family, opening it on first
** use.  The cursor remains open across calls (SQLite moves it to
** CURSOR_REQUIRESSEEK when pages are modified, restoring it on next seek).
** Caller must hold pKV->pMutex.
*/
static BtCursor *kvstoreGetReadCursor(KVColumnFamily *pCF){
  if( pCF->pReadCur ) return pCF->pReadCur;
  BtCursor *pCur = kvstoreAllocCursor();
  if( !pCur ) return NULL;
  int rc = sqlite3BtreeCursor(pCF->pKV->pBt, pCF->iTable, 0,
                               pCF->pKV->pKeyInfo, pCur);
  if( rc != SQLITE_OK ){
    sqlite3_free(pCur);
    return NULL;
  }
  pCF->pReadCur = pCur;
  return pCur;
}

/*
** Invalidate (close + free) every cached read cursor on every open CF,
** including TTL sub-CFs.
**
** MUST be called before any sqlite3BtreeCommit() that ends the persistent
** read transaction (inTrans==1 → 0).  Cached cursors opened under that
** transaction otherwise stay registered on the shared Btree: pBt->pCursor
** remains non-NULL, so unlockBtreeIfUnused() never releases the pager read
** lock.  The visible symptom is that kvstore_checkpoint() silently fails
** to truncate the WAL after the first get() on a store, because the stale
** cursor pins the read mark.
** Caller must hold pKV->pMutex.
*/
static void kvstoreInvalidateCFReadCursor(KVColumnFamily *pCF){
  if( !pCF ) return;
  if( pCF->pReadCur ){
    kvstoreFreeCursor(pCF->pReadCur);
    pCF->pReadCur = NULL;
  }
  if( pCF->pTtlKeyCF && pCF->pTtlKeyCF->pReadCur ){
    kvstoreFreeCursor(pCF->pTtlKeyCF->pReadCur);
    pCF->pTtlKeyCF->pReadCur = NULL;
  }
  if( pCF->pTtlExpiryCF && pCF->pTtlExpiryCF->pReadCur ){
    kvstoreFreeCursor(pCF->pTtlExpiryCF->pReadCur);
    pCF->pTtlExpiryCF->pReadCur = NULL;
  }
}

static void kvstoreInvalidateReadCursors(KVStore *pKV){
  int i;
  kvstoreInvalidateCFReadCursor(pKV->pDefaultCF);
  for( i = 0; i < pKV->nCF; i++ ){
    kvstoreInvalidateCFReadCursor(pKV->apCF[i]);
  }
}

/*
** Set error message (caller must hold mutex)
*/
static void kvstoreSetError(KVStore *pKV, const char *zFormat, ...){
  va_list ap;
  pKV->zErrMsg[0] = '\0';
  if( zFormat ){
    va_start(ap, zFormat);
    sqlite3_vsnprintf((int)sizeof(pKV->zErrMsg), pKV->zErrMsg, zFormat, ap);
    va_end(ap);
  }
  pKV->stats.nErrors++;
}

/*
** Get last error message
*/
const char *kvstore_errmsg(KVStore *pKV){
  const char *zMsg;

  if( !pKV ){
    return "no error";
  }

  KV_ENTER(pKV);
  if( pKV->zErrMsg[0] ){
    zMsg = pKV->zErrMsg;
  }else{
    zMsg = "no error";
  }
  KV_LEAVE(pKV);

  return zMsg;
}

/* Version of the linked library (see KVSTORE_VERSION in kvstore.h). */
const char *kvstore_libversion(void){ return KVSTORE_VERSION; }
int kvstore_libversion_number(void){ return KVSTORE_VERSION_NUMBER; }

/*
** Copy the last error message into the caller's buffer (always
** NUL-terminated, truncated to fit).  The copy is made under the handle
** mutex, so it is safe when several threads share one handle: the pointer
** returned by kvstore_errmsg() can be overwritten by another thread's error.
*/
int kvstore_errmsg_copy(KVStore *pKV, char *zBuf, int nBuf){
  if( !zBuf || nBuf <= 0 ) return KVSTORE_ERROR;
  if( !pKV ){
    sqlite3_snprintf(nBuf, zBuf, "%s", "no error");
    return KVSTORE_OK;
  }
  KV_ENTER(pKV);
  sqlite3_snprintf(nBuf, zBuf, "%s", pKV->zErrMsg[0] ? pKV->zErrMsg : "no error");
  KV_LEAVE(pKV);
  return KVSTORE_OK;
}

/*
** Validate key and value sizes (caller must hold mutex)
*/
static int kvstoreValidateKeyValue(
  KVStore *pKV,
  const void *pKey,
  int nKey,
  const void *pValue,
  int nValue
){
  if( pKey == NULL || nKey <= 0 ){
    kvstoreSetError(pKV, "invalid key: null or zero length");
    return KVSTORE_ERROR;
  }

  if( nKey > KVSTORE_MAX_KEY_SIZE ){
    kvstoreSetError(pKV, "key too large: %d bytes (max %d)",
                    nKey, KVSTORE_MAX_KEY_SIZE);
    return KVSTORE_ERROR;
  }

  if( pValue == NULL && nValue != 0 ){
    kvstoreSetError(pKV, "invalid value: null pointer with non-zero length");
    return KVSTORE_ERROR;
  }

  if( nValue > KVSTORE_MAX_VALUE_SIZE ){
    kvstoreSetError(pKV, "value too large: %d bytes (max %d)",
                    nValue, KVSTORE_MAX_VALUE_SIZE);
    return KVSTORE_ERROR;
  }

  return KVSTORE_OK;
}

/*
** Check if store is corrupted (caller must hold mutex)
*/
static int kvstoreCheckCorruption(KVStore *pKV, int rc){
  if( rc == SQLITE_CORRUPT || rc == SQLITE_NOTADB ){
    pKV->isCorrupted = 1;
    kvstoreSetError(pKV, "database corruption detected");
    return 1;
  }
  return 0;
}

/* ======================================================================
** BLOBKEY seek helper.
**
** Positions the cursor on the entry whose key matches (pKey, nKey).
** Uses BtreeIndexMoveto which goes through our custom comparison
** function.  Returns SQLITE_OK and sets *pFound=1 if an exact
** match was found; the cursor is left pointing at the entry.
** ====================================================================== */
static int kvstoreSeekKey(
  BtCursor *pCur,
  KeyInfo *pKeyInfo,
  const void *pKey, int nKey,
  int *pFound
){
  int rc;
  int res = 0;
  UnpackedRecord idxKey;  /* stack-allocated: avoids one heap malloc+free per seek */
  Mem memField;           /* placeholder aMem[0] required by comparison function */

  *pFound = 0;

  memset(&idxKey, 0, sizeof(idxKey));
  memset(&memField, 0, sizeof(memField));

  /* Point UnpackedRecord directly at the raw key bytes (not the header) */
  idxKey.pKeyInfo   = pKeyInfo;
  idxKey.aMem       = &memField;
  idxKey.u.z        = (char *)pKey;
  idxKey.n          = nKey;
  idxKey.nField     = 1;
  idxKey.default_rc = 0;  /* exact match */

  rc = sqlite3BtreeIndexMoveto(pCur, &idxKey, &res);

  if( rc == SQLITE_OK && res == 0 ){
    *pFound = 1;
  }
  return rc;
}

/*
** Position pCur at the first entry strictly greater than (pKey, nKey).
** Sets *pEof = 1 if no such entry exists.
** Uses the same UnpackedRecord pattern as kvstoreSeekKey.
*/
static int kvstoreSeekAfter(
  BtCursor *pCur,
  KeyInfo *pKeyInfo,
  const void *pKey, int nKey,
  int *pEof
){
  UnpackedRecord idxKey;
  Mem memField;
  int res = 0, rc;
  *pEof = 0;
  memset(&idxKey, 0, sizeof(idxKey));
  memset(&memField, 0, sizeof(memField));
  idxKey.pKeyInfo   = pKeyInfo;
  idxKey.aMem       = &memField;
  idxKey.u.z        = (char *)pKey;
  idxKey.n          = nKey;
  idxKey.nField     = 1;
  idxKey.default_rc = 0;
  rc = sqlite3BtreeIndexMoveto(pCur, &idxKey, &res);
  if( rc != SQLITE_OK ){ *pEof = 1; return rc; }
  if( res <= 0 ){
    /* At or before target — advance to next entry. */
    rc = sqlite3BtreeNext(pCur, 0);
    if( rc == SQLITE_DONE ){ *pEof = 1; return SQLITE_OK; }
    if( rc != SQLITE_OK ){ *pEof = 1; return rc; }
  }
  /* res > 0: cursor is already at the first entry > target. */
  *pEof = sqlite3BtreeEof(pCur);
  return SQLITE_OK;
}

/*
** Position pCur at the last entry strictly less than (pKey, nKey).
** Sets *pEof = 1 if no such entry exists.
** Mirrors kvstoreSeekAfter for reverse iteration.
*/
static int kvstoreSeekBefore(
  BtCursor *pCur,
  KeyInfo *pKeyInfo,
  const void *pKey, int nKey,
  int *pEof
){
  UnpackedRecord idxKey;
  Mem memField;
  int res = 0, rc;
  *pEof = 0;
  memset(&idxKey, 0, sizeof(idxKey));
  memset(&memField, 0, sizeof(memField));
  idxKey.pKeyInfo   = pKeyInfo;
  idxKey.aMem       = &memField;
  idxKey.u.z        = (char *)pKey;
  idxKey.n          = nKey;
  idxKey.nField     = 1;
  idxKey.default_rc = 0;
  rc = sqlite3BtreeIndexMoveto(pCur, &idxKey, &res);
  if( rc != SQLITE_OK ){ *pEof = 1; return rc; }
  if( res >= 0 ){
    /* At or after target — back up one entry. */
    rc = sqlite3BtreePrevious(pCur, 0);
    if( rc == SQLITE_DONE ){ *pEof = 1; return SQLITE_OK; }
    if( rc != SQLITE_OK ){ *pEof = 1; return rc; }
  }
  /* res < 0: cursor is already at the last entry < target. */
  *pEof = sqlite3BtreeEof(pCur);
  return SQLITE_OK;
}

/*
** Compute the prefix successor: the smallest key strictly greater than
** all keys that begin with (pPrefix, nPrefix).
**
** Scan from the last byte backward to find the first byte != 0xFF,
** increment it by 1, and truncate there.  The result is written into
** pSucc (caller must provide at least nPrefix bytes) and its length
** is stored in *pnSucc.
**
** Returns 1 if a successor was found, 0 if the entire prefix is 0xFF
** (no finite successor exists; caller must fall back to BtreeLast).
*/
static int kvstorePrefixSuccessor(
  const void *pPrefix, int nPrefix,
  unsigned char *pSucc, int *pnSucc
){
  int i;
  memcpy(pSucc, pPrefix, nPrefix);
  for( i = nPrefix - 1; i >= 0; i-- ){
    if( pSucc[i] != 0xFF ){
      pSucc[i]++;
      *pnSucc = i + 1;
      return 1;
    }
  }
  *pnSucc = 0;
  return 0; /* all 0xFF — no finite successor */
}

/* ======================================================================
** INTKEY helpers for the CF metadata table (internal only).
** The metadata table stores CF name → root page mappings using INTKEY
** with FNV-1a hash as rowid.
** ====================================================================== */
#ifndef KVSTORE_MAX_COLLISION_PROBES
# define KVSTORE_MAX_COLLISION_PROBES 64
#endif

static i64 kvstoreMetaHashKey(const void *pKey, int nKey){
  const unsigned char *p = (const unsigned char *)pKey;
  u64 hash = (u64)14695981039346656037ULL;
  int i;
  for(i = 0; i < nKey; i++){
    hash ^= (u64)p[i];
    hash *= (u64)1099511628211ULL;
  }
  hash &= 0x7FFFFFFFFFFFFFFFULL;
  if( hash == 0 ) hash = 1;
  return (i64)hash;
}

static int kvstoreMetaSeekKey(
  BtCursor *pCur,
  const void *pKey, int nKey,
  int *pFound,
  i64 *pRowid
){
  i64 baseHash = kvstoreMetaHashKey(pKey, nKey);
  int probe;
  *pFound = 0;
  for(probe = 0; probe < KVSTORE_MAX_COLLISION_PROBES; probe++){
    i64 tryRowid = baseHash + probe;
    int res = 0;
    int rc = sqlite3BtreeTableMoveto(pCur, tryRowid, 0, &res);
    if( rc != SQLITE_OK ) return rc;
    if( res != 0 ) return SQLITE_OK;
    u32 payloadSz = kvstorePayloadSize(pCur);
    if( (int)payloadSz >= 4 + nKey ){
      unsigned char hdr[4];
      rc = sqlite3BtreePayload(pCur, 0, 4, hdr);
      if( rc != SQLITE_OK ) return rc;
      int storedKeyLen = kvstoreGetLen(hdr);
      if( storedKeyLen == nKey ){
        void *storedKey = sqlite3Malloc(nKey);
        if( storedKey == 0 ) return SQLITE_NOMEM;
        rc = sqlite3BtreePayload(pCur, 4, nKey, storedKey);
        if( rc != SQLITE_OK ){ sqlite3_free(storedKey); return rc; }
        int match = (memcmp(storedKey, pKey, nKey) == 0);
        sqlite3_free(storedKey);
        if( match ){
          *pFound = 1;
          if( pRowid ) *pRowid = tryRowid;
          return SQLITE_OK;
        }
      }
    }
  }
  return SQLITE_OK;
}

/* Write a tombstone into the metadata row at rowid.
** A tombstone is a 4-byte payload with key_len=0. kvstoreMetaSeekKey skips
** it naturally (payloadSz < 4+nKey for any non-empty CF name), so probing
** continues past it. kvstoreMetaFindSlot treats it as a reusable slot. */
static int kvstoreMetaWriteTombstone(BtCursor *pCur, i64 rowid){
  static const unsigned char zeroHdr[4] = {0, 0, 0, 0};
  BtreePayload payload;
  memset(&payload, 0, sizeof(payload));
  payload.nKey  = rowid;
  payload.pData = (void*)zeroHdr;
  payload.nData = 4;
  return sqlite3BtreeInsert(pCur, &payload, 0, 0);
}

static int kvstoreMetaFindSlot(
  BtCursor *pCur,
  const void *pKey, int nKey,
  i64 *pRowid
){
  i64 baseHash = kvstoreMetaHashKey(pKey, nKey);
  int probe;
  for(probe = 0; probe < KVSTORE_MAX_COLLISION_PROBES; probe++){
    i64 tryRowid = baseHash + probe;
    int res = 0;
    int rc = sqlite3BtreeTableMoveto(pCur, tryRowid, 0, &res);
    if( rc != SQLITE_OK ) return rc;
    if( res != 0 ){
      /* Completely empty slot — use it. */
      *pRowid = tryRowid;
      return SQLITE_OK;
    }
    /* Check for a tombstone (key_len == 0) — reusable. */
    u32 payloadSz = kvstorePayloadSize(pCur);
    if( payloadSz == 4 ){
      unsigned char hdr[4];
      rc = sqlite3BtreePayload(pCur, 0, 4, hdr);
      if( rc != SQLITE_OK ) return rc;
      int storedKeyLen = kvstoreGetLen(hdr);
      if( storedKeyLen == 0 ){
        *pRowid = tryRowid;
        return SQLITE_OK;
      }
    }
  }
  return SQLITE_FULL;
}

/*
** Create whatever part of the store's skeleton is missing, in ONE write
** transaction (caller must hold mutex):
**   - the default CF table, root in meta[META_DEFAULT_CF_ROOT];
**   - the CF metadata table, root in meta[META_CF_METADATA_ROOT], with
**     meta[META_CF_COUNT] = 1 (the default CF).
**
** A new store used to be built with two commits (default CF, then the CF
** metadata table).  A power loss between them left a store whose default
** CF existed but whose CF metadata table did not: it opened and passed
** kvstore_integrity_check, yet every column-family call failed with
** KVSTORE_CORRUPT, for good.  Now a new store is created atomically, and a
** store left in that state by an older version is repaired here: with no
** CF metadata table there can be no named column families, so an empty
** one (count 1) is exactly right, and the default CF's data is kept.
**
** The meta values are re-read under the write lock, so a connection that
** loses a race to initialise the same new file uses the winner's tables.
** On success *pDefaultRoot and *pMetaRoot hold the roots.
*/
static int kvstoreInitSkeleton(KVStore *pKV, u32 *pDefaultRoot, u32 *pMetaRoot){
  int rc;
  u32 dflt = 0, meta = 0;
  Pgno pgno = 0;

  rc = sqlite3BtreeBeginTrans(pKV->pBt, 1, 0);
  if( rc != SQLITE_OK ) return rc;
  sqlite3BtreeGetMeta(pKV->pBt, META_DEFAULT_CF_ROOT, &dflt);
  sqlite3BtreeGetMeta(pKV->pBt, META_CF_METADATA_ROOT, &meta);

  if( dflt == 0 ){
    /* Default CF table (BLOBKEY: keys stored lexicographically). */
    rc = sqlite3BtreeCreateTable(pKV->pBt, &pgno, BTREE_BLOBKEY);
    if( rc == SQLITE_OK ) rc = sqlite3BtreeUpdateMeta(pKV->pBt, META_DEFAULT_CF_ROOT, pgno);
    dflt = (u32)pgno;
  }
  if( rc == SQLITE_OK && meta == 0 ){
    /* CF metadata table (INTKEY). */
    rc = sqlite3BtreeCreateTable(pKV->pBt, &pgno, BTREE_INTKEY);
    if( rc == SQLITE_OK ) rc = sqlite3BtreeUpdateMeta(pKV->pBt, META_CF_METADATA_ROOT, pgno);
    if( rc == SQLITE_OK ) rc = sqlite3BtreeUpdateMeta(pKV->pBt, META_CF_COUNT, 1);
    meta = (u32)pgno;
  }
  if( rc != SQLITE_OK ){
    kvstoreBtreeRollback(pKV);
    return rc;
  }
  rc = kvstoreBtreeCommit(pKV);   /* rolls back itself on failure */
  if( rc != SQLITE_OK ) return rc;
  *pDefaultRoot = dflt;
  *pMetaRoot = meta;
  return SQLITE_OK;
}

/* ======================================================================
** Busy-handler callback for kvstore_open_v2(busyTimeout > 0).
**
** SQLite calls this every time a lock cannot be acquired.  We sleep 1 ms
** per call and give up once the total elapsed time exceeds busyTimeout.
**
** pArg — points to a KVBusyCtx embedded in the KVStore allocation.
** nBusy — number of previous busy calls for this operation.
** Returns 1 to retry, 0 to surface SQLITE_BUSY to the caller.
** ====================================================================== */
typedef struct KVBusyCtx KVBusyCtx;
struct KVBusyCtx {
  int timeoutMs;    /* maximum wait in milliseconds */
  sqlite3_vfs *pVfs;
};

static int kvstoreBusyHandler(void *pArg, int nBusy){
  KVBusyCtx *ctx = (KVBusyCtx *)pArg;
  /* Each call represents ~1 ms of waiting (one 1000-µs sleep below). */
  if( nBusy * 1 >= ctx->timeoutMs ) return 0;  /* give up */
  sqlite3OsSleep(ctx->pVfs, 1000);              /* sleep 1 ms */
  return 1;                                     /* retry */
}

/* ======================================================================
** Shared teardown helper — releases all resources owned by a partially or
** fully initialised KVStore.  Used by both kvstore_open_v2 error paths
** and kvstore_close.
** ====================================================================== */
/* Free all resources owned by one KVColumnFamily struct (no lock needed). */
static void kvstoreFreeCFStruct(KVColumnFamily *pCF){
  if( !pCF ) return;
  if( pCF->pTtlKeyCF ){
    KVColumnFamily *p = pCF->pTtlKeyCF;
    if( p->pReadCur ) kvstoreFreeCursor(p->pReadCur);
    sqlite3_free(p->zName); sqlite3_free(p);
  }
  if( pCF->pTtlExpiryCF ){
    KVColumnFamily *p = pCF->pTtlExpiryCF;
    if( p->pReadCur ) kvstoreFreeCursor(p->pReadCur);
    sqlite3_free(p->zName); sqlite3_free(p);
  }
  if( pCF->pReadCur ) kvstoreFreeCursor(pCF->pReadCur);
  sqlite3_free(pCF->zName);
  sqlite3_free(pCF);
}

/*
** Count the number of entries in pCF's B-tree.
** Used to initialize nTtlActive accurately at open time.
** Caller must hold pKV->pMutex and have an active transaction.
*/
static int kvstoreCountCFEntries(KVStore *pKV, KVColumnFamily *pCF){
  BtCursor *pCur = kvstoreAllocCursor();
  if( !pCur ) return 0;
  int rc = sqlite3BtreeCursor(pKV->pBt, pCF->iTable, 0, pKV->pKeyInfo, pCur);
  if( rc != SQLITE_OK ){ sqlite3_free(pCur); return 0; }
  i64 count = 0;
  /* sqlite3BtreeCount reads interior-page cell counts — O(pages), not
  ** O(entries) like a BtreeFirst/BtreeNext scan, which made open time
  ** proportional to the number of TTL keys. */
  rc = sqlite3BtreeCount(pKV->db, pCur, &count);
  if( rc != SQLITE_OK ) count = 0;
  kvstoreFreeCursor(pCur);
  return (int)(count > 0x7FFFFFFF ? 0x7FFFFFFF : count);
}

/*
** May pCF hold keys with a TTL?  Gate for every lazy-expiry check.
** A count above 0 is trusted (too high only costs an extra lookup).  A 0 on
** a stale CF (see kvstoreMarkTtlStale) is re-checked against the TTL key CF.
** Caller must hold pKV->pMutex and have an active transaction.
*/
static int kvstoreTtlActive(KVColumnFamily *pCF){
  if( !pCF->hasTtl || !pCF->pTtlKeyCF ) return 0;
  if( pCF->nTtlActive > 0 ) return 1;
  if( pCF->ttlStale ){
    KVStore *pKV = pCF->pKV;
    BtCursor *pCur = kvstoreAllocCursor();
    i64 count = 0;
    int rc = pCur ? sqlite3BtreeCursor(pKV->pBt, pCF->pTtlKeyCF->iTable, 0,
                                       pKV->pKeyInfo, pCur)
                  : SQLITE_NOMEM;
    if( rc == SQLITE_OK ) rc = sqlite3BtreeCount(pKV->db, pCur, &count);
    if( pCur ) kvstoreFreeCursor(pCur);
    /* On error stay stale and assume TTL keys exist (safe direction). */
    if( rc != SQLITE_OK ) return 1;
    pCF->nTtlActive = (int)(count > 0x7FFFFFFF ? 0x7FFFFFFF : count);
    pCF->ttlStale = 0;
  }
  return pCF->nTtlActive > 0;
}

static void kvstoreTeardownNoLock(KVStore *pKV){
  int i;
  if( pKV->pDefaultCF ){
    kvstoreFreeCFStruct(pKV->pDefaultCF);
    pKV->pDefaultCF = 0;
  }
  for( i = 0; i < pKV->nCF; i++ ){
    if( pKV->apCF[i] ) kvstoreFreeCFStruct(pKV->apCF[i]);
  }
  sqlite3_free(pKV->apCF);
  sqlite3_free(pKV->aRootUndo);
  if( pKV->pBt ) sqlite3BtreeClose(pKV->pBt);
  sqlite3_free(pKV->pKeyInfo);
  /* Free the busy-handler context if we allocated one */
  if( pKV->db ){
    sqlite3_free(pKV->db->busyHandler.pBusyArg);
    if( pKV->db->mutex ) sqlite3_mutex_free(pKV->db->mutex);
    sqlite3_free(pKV->db);
  }
}

/*
** Run a PASSIVE auto-checkpoint after a successful write commit once the WAL
** holds at least walAutoCkptPages pages (frames) — the rule SQLite's own
** default wal hook uses (1000 pages by default; 0 = disabled).
**
** The page count comes from sqlite3PagerWalCallback(): the number of frames
** in the WAL as of the last commit (0 when not in WAL mode, or when no commit
** happened since the previous call).  Reading it also resets it, exactly as
** SQLite's VDBE does before invoking its wal hook.
**
** Why it matters: without checkpoints the WAL grows to the size of the
** database, and every page-cache miss must then search a WAL index whose
** cost grows with the WAL (one hash table per 4096 frames) and read the page
** from the WAL file.  Measured on 1M rows this cost 8-16% on reads.
**
** PASSIVE never blocks; if another connection is reading old frames it just
** copies what it can, and the attempt is repeated after a later commit.
** Must be called in the TRANS_NONE window (after the commit, before the
** persistent read transaction is restored): checkpoints need TRANS_NONE.
*/
static void kvstoreAutoCheckpoint(KVStore *pKV){
  int nFrame = sqlite3PagerWalCallback(sqlite3BtreePager(pKV->pBt));
  pKV->stats.nWalCommits++;
  if( pKV->walAutoCkptPages > 0 && nFrame >= pKV->walAutoCkptPages ){
    if( sqlite3BtreeCheckpoint(pKV->pBt, SQLITE_CHECKPOINT_PASSIVE, NULL, NULL)
          == SQLITE_OK ){
      pKV->stats.nCheckpoints++;
    }
  }
}

/* Early forward declarations needed by kvstore_open_v2. */
static int kvstoreCfOpenInternal(KVStore*, const char*, KVColumnFamily**);
static void kvstoreClearOrphanTtl(KVStore*, KVColumnFamily*, KVColumnFamily*);
static void kvstoreReleaseTxnHold(KVStore*);
static int kvstoreRawBtreeGet(KVStore*, int, const void*, int, void**, int*);
static int kvstoreRegisterCF(KVStore*, KVColumnFamily*);
static void kvstoreUnregisterCF(KVStore*, KVColumnFamily*);
static int kvstoreDropHiddenCFNoLock(KVStore*, const char*);
static int kvstoreEnsureWrite(KVStore*, int*);
static int kvstoreFinishWrite(KVStore*, int, int);
int kvstoreGetOrCreateInternalCF(KVStore*, const char*, KVColumnFamily**);
int kvstoreRenameHiddenCF(KVStore*, const char*, const char*);

/*
** Open a key-value store with full configuration control.
*/
int kvstore_open_v2(
  const char *zFilename,
  KVStore **ppKV,
  const KVStoreConfig *pConfig
){
  KVStore *pKV;
  int rc;

  /* Resolve configuration — use defaults for any zero/unset field */
  int journalMode  = pConfig ? pConfig->journalMode  : KVSTORE_JOURNAL_WAL;
  int syncLevel    = pConfig ? pConfig->syncLevel    : KVSTORE_SYNC_NORMAL;
  int cacheSize    = pConfig ? pConfig->cacheSize    : 0;
  int pageSize     = pConfig ? pConfig->pageSize     : 0;
  int readOnly     = pConfig ? pConfig->readOnly     : 0;
  int busyTimeout  = pConfig ? pConfig->busyTimeout  : 0;

  /* 0 = default.  Negative = a memory budget in KiB (SQLite semantics: the
  ** page count is derived from the page size), useful on small devices. */
  if( cacheSize == 0 ) cacheSize = KVSTORE_DEFAULT_CACHE_SIZE;

  if( ppKV == NULL ){
    return KVSTORE_ERROR;
  }
  *ppKV = NULL;

  /* 0 = default, so a zero-filled config gets WAL + NORMAL (not the least
  ** safe choices).  Unknown values are rejected rather than guessed. */
  if( journalMode == 0 ) journalMode = KVSTORE_JOURNAL_WAL;
  if( syncLevel == 0 )   syncLevel   = KVSTORE_SYNC_NORMAL;
  if( journalMode != KVSTORE_JOURNAL_WAL && journalMode != KVSTORE_JOURNAL_DELETE ){
    return KVSTORE_ERROR;
  }
  if( syncLevel != KVSTORE_SYNC_OFF && syncLevel != KVSTORE_SYNC_NORMAL
   && syncLevel != KVSTORE_SYNC_FULL ){
    return KVSTORE_ERROR;
  }

  /* One-time SQLite library initialisation */
  rc = sqlite3_initialize();
  if( rc != SQLITE_OK ) return rc;

  /* Allocate KVStore structure */
  pKV = (KVStore*)sqlite3MallocZero(sizeof(KVStore));
  if( pKV == NULL ){
    return KVSTORE_NOMEM;
  }

  /* The handle's one lock, always created: an uncontended recursive mutex
  ** costs a few tens of nanoseconds per call.  NULL is not an error when
  ** mutexes are switched off at run time (SQLITE_CONFIG_SINGLETHREAD):
  ** KV_ENTER / KV_LEAVE then do nothing.  (With -DSQLITE_THREADSAFE=0 the
  ** allocation is a no-op macro that never returns NULL.) */
  pKV->pMutex = sqlite3MutexAlloc(SQLITE_MUTEX_RECURSIVE);
  if( !pKV->pMutex && sqlite3GlobalConfig.bCoreMutex ){
    sqlite3_free(pKV);
    return KVSTORE_NOMEM;
  }

  /* Create a minimal sqlite3 structure (required by btree) */
  pKV->db = (sqlite3*)sqlite3MallocZero(sizeof(sqlite3));
  if( pKV->db == NULL ){
    sqlite3_mutex_free(pKV->pMutex);
    sqlite3_free(pKV);
    return KVSTORE_NOMEM;
  }
  pKV->db->mutex = sqlite3MutexAlloc(SQLITE_MUTEX_RECURSIVE);
  pKV->db->aLimit[SQLITE_LIMIT_LENGTH] = SQLITE_MAX_LENGTH;

  /* Install busy handler if a positive timeout was requested */
  if( busyTimeout > 0 ){
    KVBusyCtx *ctx = (KVBusyCtx*)sqlite3MallocZero(sizeof(KVBusyCtx));
    if( !ctx ){
      sqlite3_mutex_free(pKV->db->mutex);
      sqlite3_free(pKV->db);
      sqlite3_mutex_free(pKV->pMutex);
      sqlite3_free(pKV);
      return KVSTORE_NOMEM;
    }
    ctx->timeoutMs = busyTimeout;
    ctx->pVfs      = sqlite3_vfs_find(0);
    pKV->db->busyHandler.xBusyHandler = kvstoreBusyHandler;
    pKV->db->busyHandler.pBusyArg     = ctx;
    pKV->db->busyTimeout              = busyTimeout;
  }

  /* Choose VFS flags based on readOnly */
  int vfsFlags = readOnly
    ? (SQLITE_OPEN_READONLY  | SQLITE_OPEN_MAIN_DB)
    : (SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_MAIN_DB);

  /* sqlite3BtreeOpen's pager scans one byte past the filename's null
  ** terminator looking for URI key=value params (SQLite internal double-null
  ** convention).  For real file paths, provide a copy with an extra trailing
  ** '\0' so the scan exits immediately and ASAN does not flag the read.
  ** NULL / empty filenames (in-memory DBs) go through unchanged — pager.c
  ** already guards those with `if(zFilename && zFilename[0])`. */
  char *zFnBuf = NULL;
  if( zFilename && zFilename[0] ){
    int nFn = (int)strlen(zFilename);
    zFnBuf = sqlite3_malloc(nFn + 2);
    if( !zFnBuf ){
      kvstoreTeardownNoLock(pKV);
      sqlite3_mutex_free(pKV->pMutex);
      sqlite3_free(pKV);
      return KVSTORE_NOMEM;
    }
    memcpy(zFnBuf, zFilename, nFn + 1);
    zFnBuf[nFn + 1] = '\0';
  }

  /* Open the btree */
  rc = sqlite3BtreeOpen(
    sqlite3_vfs_find(0),
    zFnBuf ? zFnBuf : zFilename,
    pKV->db,
    &pKV->pBt,
    0,           /* no btree flags */
    vfsFlags
  );
  sqlite3_free(zFnBuf);
  if( rc != SQLITE_OK ){
    kvstoreSetError(pKV, "failed to open btree: error %d", rc);
    kvstoreTeardownNoLock(pKV);
    sqlite3_mutex_free(pKV->pMutex);
    sqlite3_free(pKV);
    return rc;
  }

  /* Set page size for new databases (must be before any write transaction).
  ** sqlite3BtreeSetPageSize returns SQLITE_READONLY for existing databases
  ** (page size already fixed) — silently ignore that. */
  if( pageSize > 0 ){
    int psRc = sqlite3BtreeSetPageSize(pKV->pBt, pageSize, -1, 0);
    if( psRc != SQLITE_OK && psRc != SQLITE_READONLY ){
      kvstoreSetError(pKV, "failed to set page size: error %d", psRc);
      kvstoreTeardownNoLock(pKV);
      sqlite3_mutex_free(pKV->pMutex);
      sqlite3_free(pKV);
      return psRc;
    }
  }

  /* Set cache size */
  sqlite3BtreeSetCacheSize(pKV->pBt, cacheSize);

  /* Set synchronous level via pager flags.
  ** PAGER_CACHESPILL allows dirty pages to spill under memory pressure. */
  {
    unsigned syncFlag =
        syncLevel == KVSTORE_SYNC_OFF  ? PAGER_SYNCHRONOUS_OFF
      : syncLevel == KVSTORE_SYNC_FULL ? PAGER_SYNCHRONOUS_FULL
      :                                  PAGER_SYNCHRONOUS_NORMAL;
    syncFlag |= PAGER_CACHESPILL;
    sqlite3_mutex_enter(pKV->db->mutex);
    sqlite3BtreeSetPagerFlags(pKV->pBt, syncFlag);
    sqlite3_mutex_leave(pKV->db->mutex);
  }

  if( !readOnly ){
    /* Enable incremental auto-vacuum.  Must happen before SetVersion.
    ** SQLITE_READONLY returned for existing databases — that is expected. */
    int avRc = sqlite3BtreeSetAutoVacuum(pKV->pBt, BTREE_AUTOVACUUM_INCR);
    if( avRc != SQLITE_OK && avRc != SQLITE_READONLY ){
      kvstoreSetError(pKV, "failed to set auto-vacuum mode: error %d", avRc);
      kvstoreTeardownNoLock(pKV);
      sqlite3_mutex_free(pKV->pMutex);
      sqlite3_free(pKV);
      return avRc;
    }

    /* Set journal mode (WAL or delete-journal).
    ** sqlite3BtreeSetVersion(2) writes the WAL marker into the header.
    ** sqlite3BtreeSetVersion(1) reverts to rollback-journal mode. */
    {
      int ver = (journalMode == KVSTORE_JOURNAL_WAL) ? 2 : 1;
      rc = sqlite3BtreeSetVersion(pKV->pBt, ver);
      if( rc == SQLITE_OK ){
        rc = kvstoreBtreeCommit(pKV);  /* SetVersion leaves a txn open */
      }
      if( rc != SQLITE_OK ){
        kvstoreSetError(pKV, "failed to set journal mode: error %d", rc);
        kvstoreTeardownNoLock(pKV);
        sqlite3_mutex_free(pKV->pMutex);
        sqlite3_free(pKV);
        return rc;
      }
    }
  }

  /* Check whether this is a new or existing database */
  u32 defaultCFRoot = 0;
  u32 cfMetaRoot    = 0;

  rc = sqlite3BtreeBeginTrans(pKV->pBt, 0, 0);
  if( rc != SQLITE_OK ){
    kvstoreSetError(pKV, "failed to begin read transaction: error %d", rc);
    kvstoreTeardownNoLock(pKV);
    sqlite3_mutex_free(pKV->pMutex);
    sqlite3_free(pKV);
    return rc;
  }
  sqlite3BtreeGetMeta(pKV->pBt, META_DEFAULT_CF_ROOT, &defaultCFRoot);
  sqlite3BtreeGetMeta(pKV->pBt, META_CF_METADATA_ROOT, &cfMetaRoot);
  kvstoreBtreeCommit(pKV);

  /* A new store (no default CF), or one whose creation was interrupted by
  ** an older version (default CF but no CF metadata table): build what is
  ** missing, atomically.  See kvstoreInitSkeleton(). */
  if( defaultCFRoot == 0 || cfMetaRoot == 0 ){
    if( readOnly ){
      if( defaultCFRoot == 0 ){
        /* Cannot initialise a brand-new database in read-only mode */
        kvstoreSetError(pKV, "cannot open empty database read-only");
      }else{
        kvstoreSetError(pKV, "store was not fully initialised (its creation "
                             "was interrupted); open it read-write once to "
                             "repair it");
      }
      kvstoreTeardownNoLock(pKV);
      sqlite3_mutex_free(pKV->pMutex);
      sqlite3_free(pKV);
      return KVSTORE_READONLY;
    }
    rc = kvstoreInitSkeleton(pKV, &defaultCFRoot, &cfMetaRoot);
    if( rc != SQLITE_OK ){
      kvstoreTeardownNoLock(pKV);
      sqlite3_mutex_free(pKV->pMutex);
      sqlite3_free(pKV);
      return rc;
    }
  }

  /* Open the default CF */
  {
    KVColumnFamily *pCF = (KVColumnFamily*)sqlite3MallocZero(sizeof(KVColumnFamily));
    if( !pCF ){
      kvstoreTeardownNoLock(pKV);
      sqlite3_mutex_free(pKV->pMutex);
      sqlite3_free(pKV);
      return KVSTORE_NOMEM;
    }
    pCF->pKV    = pKV;
    pCF->zName  = sqliteStrDup(DEFAULT_CF_NAME);
    pCF->iTable = (int)defaultCFRoot;
    pCF->refCount = 1;
    pKV->pDefaultCF = pCF;
    pKV->iMetaTable = (int)cfMetaRoot;
  }

  /* Allocate a shared KeyInfo used by all BLOBKEY data-table cursors */
  {
    KeyInfo *pKI = (KeyInfo*)sqlite3MallocZero(SZ_KEYINFO(1));
    if( !pKI ){
      kvstoreTeardownNoLock(pKV);
      sqlite3_mutex_free(pKV->pMutex);
      sqlite3_free(pKV);
      return KVSTORE_NOMEM;
    }
    pKI->nRef      = 1;
    pKI->enc       = SQLITE_UTF8;
    pKI->nKeyField = 1;
    pKI->nAllField = 1;
    pKI->db        = pKV->db;
    pKI->aSortFlags = 0;
    pKI->aColl[0]  = 0;
    pKV->pKeyInfo  = pKI;
  }

  /* Keep a persistent read transaction open to avoid per-operation
  ** BeginTrans/Commit overhead on the hot read path. */
  {
    int rcR = sqlite3BtreeBeginTrans(pKV->pBt, 0, 0);
    if( rcR == SQLITE_OK ) pKV->inTrans = 1;
    /* Non-fatal if it fails; auto-trans will handle individual operations. */
  }

  /* WAL auto-checkpoint config.
  ** walAutoCheckpoint: 0 = default page threshold, < 0 = off, N = N pages. */
  {
    int n = pConfig ? pConfig->walAutoCheckpoint : 0;
    pKV->walAutoCkptPages = n == 0 ? KVSTORE_DEFAULT_WAL_AUTOCHECKPOINT
                          : n < 0  ? 0 : n;
  }

  /* Probe for existing TTL index CFs from a previous session (default CF). */
  {
    char zKeyName[SNKV_TTL_NAME_BUFLEN], zExpName[SNKV_TTL_NAME_BUFLEN];
    snprintf(zKeyName, SNKV_TTL_NAME_BUFLEN, "%s%s", SNKV_TTL_KEY_PREFIX, DEFAULT_CF_NAME);
    snprintf(zExpName, SNKV_TTL_NAME_BUFLEN, "%s%s", SNKV_TTL_EXP_PREFIX, DEFAULT_CF_NAME);
    KVColumnFamily *pKeyCF = NULL, *pExpCF = NULL;
    KV_ENTER(pKV);
    int rcKey = kvstoreCfOpenInternal(pKV, zKeyName, &pKeyCF);
    int rcExp = kvstoreCfOpenInternal(pKV, zExpName, &pExpCF);
    if( rcKey == KVSTORE_OK && rcExp == KVSTORE_OK ){
      pKV->pDefaultCF->pTtlKeyCF    = pKeyCF;
      pKV->pDefaultCF->pTtlExpiryCF = pExpCF;
      pKV->pDefaultCF->hasTtl       = 1;
      pKV->pDefaultCF->nTtlActive   = kvstoreCountCFEntries(pKV, pKeyCF);
    } else if( !readOnly ){
      /* One TTL index without the other: a partial-write orphan. */
      kvstoreClearOrphanTtl(pKV, pKeyCF, pExpCF);
    } else {
      if( pKeyCF ) kvstoreFreeCFStruct(pKeyCF);
      if( pExpCF ) kvstoreFreeCFStruct(pExpCF);
    }
    KV_LEAVE(pKV);
  }

  /* Reject plain opens on encrypted stores — caller must use kvstore_open_encrypted.
  ** Skip this check when allowEncrypted is set (used by kvstore_open_encrypted itself). */
  if( !( pConfig && pConfig->allowEncrypted ) ){
    KVColumnFamily *pAuthProbe = NULL;
    KV_ENTER(pKV);
    int authRc = kvstoreCfOpenInternal(pKV, SNKV_AUTH_CF_NAME, &pAuthProbe);
    int isEncrypted = 0;
    if( authRc == KVSTORE_OK ){
      void *pSalt = NULL; int nSalt = 0;
      int saltRc = kvstoreRawBtreeGet(pKV, pAuthProbe->iTable,
                                      SNKV_AUTH_KEY_SALT, (int)strlen(SNKV_AUTH_KEY_SALT),
                                      &pSalt, &nSalt);
      if( pSalt ) sqlite3_free(pSalt);
      if( saltRc == KVSTORE_OK ) isEncrypted = 1;
      kvstoreFreeCFStruct(pAuthProbe);
    }
    KV_LEAVE(pKV);
    if( isEncrypted ){
      if( pKV->inTrans ){
        kvstoreBtreeRollback(pKV);
        pKV->inTrans = 0;
      }
      kvstoreTeardownNoLock(pKV);
      sqlite3_mutex_free(pKV->pMutex);
      sqlite3_free(pKV);
      return KVSTORE_AUTH_FAILED;
    }
  }

  *ppKV = pKV;
  return KVSTORE_OK;
}

/*
** Open a key-value store database file (simplified interface).
** Delegates to kvstore_open_v2 with journalMode set and all other
** fields at their defaults.
*/
int kvstore_open(
  const char *zFilename,
  KVStore **ppKV,
  int journalMode
){
  KVStoreConfig cfg;
  memset(&cfg, 0, sizeof(cfg));
  cfg.journalMode = journalMode;
  cfg.syncLevel   = KVSTORE_SYNC_NORMAL;
  return kvstore_open_v2(zFilename, ppKV, &cfg);
}

/*
** Close a key-value store.
*/
int kvstore_close(KVStore *pKV){
  int rc, i;

  if( pKV == NULL ){
    return KVSTORE_OK;
  }

  /* Acquire mutex and signal closure so racing threads bail out cleanly.
  ** If another thread holds a write transaction on this handle, this waits
  ** until it commits or rolls back. */
  KV_ENTER(pKV);
  pKV->closing = 1;

  /* Rollback any active transaction */
  if( pKV->inTrans ){
    kvstoreBtreeRollback(pKV);
    pKV->inTrans = 0;
  }
  /* Closing inside our own kvstore_begin: drop that extra hold so the
  ** mutex is unlocked before it is freed below. */
  kvstoreReleaseTxnHold(pKV);

  /* Wipe encryption key from memory */
  if( pKV->bEncrypted ){
    kvstoreEncWipe(pKV->aEncKey, sizeof(pKV->aEncKey));
    pKV->bEncrypted = 0;
  }

  /* Force-close any iterators the caller left open.  Close each B-tree
  ** cursor now (before the B-tree is torn down) and null out the pCF
  ** pointer so that a subsequent kvstore_iterator_close() call by the
  ** caller becomes a harmless no-op rather than a use-after-free crash. */
  {
    KVIterator *pIter = pKV->pIterList;
    while( pIter ){
      KVIterator *pNext = pIter->pNext;
      if( pIter->pCur ){
        kvstoreFreeCursor(pIter->pCur);
        pIter->pCur = NULL;
      }
      pIter->ownsTrans = 0;  /* transaction already rolled back above */
      pIter->pCF = NULL;     /* prevent use-after-free in iterator_close */
      pIter->isValid = 0;
      pIter->pNext = NULL;
      pIter = pNext;
    }
    pKV->pIterList = NULL;
  }

  /* Close all open column families (including TTL index CFs) */
  kvstoreFreeCFStruct(pKV->pDefaultCF);
  pKV->pDefaultCF = NULL;

  for(i = 0; i < pKV->nCF; i++){
    kvstoreFreeCFStruct(pKV->apCF[i]);
  }
  sqlite3_free(pKV->apCF);
  sqlite3_free(pKV->aRootUndo);

  /* Close the btree */
  rc = sqlite3BtreeClose(pKV->pBt);

  /* Free shared KeyInfo */
  sqlite3_free(pKV->pKeyInfo);

  /* Free db resources (including busy-handler context if installed) */
  if( pKV->db->busyHandler.pBusyArg ){
    sqlite3_free(pKV->db->busyHandler.pBusyArg);
  }
  if( pKV->db->mutex ){
    sqlite3_mutex_free(pKV->db->mutex);
  }
  sqlite3_free(pKV->db);

  /* Release and free mutex */
  KV_LEAVE(pKV);
  sqlite3_mutex_free(pKV->pMutex);

  sqlite3_free(pKV);

  return rc;
}

/*
** Begin a transaction.
*/
int kvstore_begin(KVStore *pKV, int wrflag){
  int rc;

  if( pKV == NULL ){
    return KVSTORE_ERROR;
  }

  KV_ENTER(pKV);

  if( pKV->closing ){
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  if( pKV->isCorrupted ){
    kvstoreSetError(pKV, "cannot begin transaction: database is corrupted");
    KV_LEAVE(pKV);
    return KVSTORE_CORRUPT;
  }

  if( pKV->inTrans == 2 ){
    /* Write transaction already active — reject */
    kvstoreSetError(pKV, "transaction already active");
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  if( pKV->inTrans == 1 && !wrflag ){
    /* Persistent read is already open; just reuse it */
    KV_LEAVE(pKV);
    return KVSTORE_OK;
  }

  /* inTrans==1 && wrflag: SQLite forbids upgrading a read that holds the
  ** WAL checkpoint slot (readLock==0) — always SQLITE_BUSY.  Release the
  ** persistent read cleanly and then open a fresh write transaction instead.
  ** inTrans==0          : open a fresh read or write transaction directly. */
  if( pKV->inTrans == 1 ){
    kvstoreInvalidateReadCursors(pKV);
    kvstoreBtreeCommit(pKV);
    pKV->inTrans = 0;
  }

  rc = sqlite3BtreeBeginTrans(pKV->pBt, wrflag, 0);
  if( rc == SQLITE_OK ){
    pKV->inTrans = wrflag ? 2 : 1;
    if( wrflag && pKV->pMutex ){         /* NULL only with mutexes off */
      /* Keep the handle locked until commit/rollback: the extra enter
      ** survives the KV_LEAVE below.  Other threads sharing this handle
      ** now wait instead of slipping into this transaction. */
      sqlite3_mutex_enter(pKV->pMutex);
      pKV->txnHeld = 1;
    }
  }else{
    kvstoreCheckCorruption(pKV, rc);
    kvstoreSetError(pKV, "failed to begin transaction: error %d", rc);
    /* Restore persistent read so subsequent gets don't pay per-call overhead. */
    if( sqlite3BtreeBeginTrans(pKV->pBt, 0, 0) == SQLITE_OK ){
      pKV->inTrans = 1;
    }
  }

  KV_LEAVE(pKV);
  return rc;
}

/* Forward declaration — defined near kvstoreEnsureWrite below. */
static void kvstoreRestorePersistentRead(KVStore *pKV);

/*
** Drop the extra mutex hold taken by kvstore_begin(write) once the
** transaction has ended.  Caller holds pKV->pMutex (the normal hold).
*/
static void kvstoreReleaseTxnHold(KVStore *pKV){
  if( pKV->txnHeld && pKV->inTrans != 2 ){
    pKV->txnHeld = 0;
    sqlite3_mutex_leave(pKV->pMutex);
  }
}

/*
** A CF's TTL indexes come in pairs (__snkv_ttl_k__ + __snkv_ttl_e__).  If only
** one exists — a partial-write orphan — EMPTY it (sqlite3BtreeClearTable)
** rather than drop it.  Clearing keeps the root page, so no table moves: a
** drop could move the table of a CF whose handle is being opened and not yet
** registered, leaving that handle on a stale root.  Because nothing moves,
** this is safe with iterators open, and inside the caller's write
** transaction it simply becomes part of it (if they roll back, the next open
** clears again).  The emptied table is reused by the next put_ttl, so stale
** index rows can never apply to the CF's keys.  Best effort: on failure the
** orphan is left for the next open.  Frees both structs (either may be NULL).
** Caller holds pKV->pMutex.
*/
static void kvstoreClearOrphanTtl(
  KVStore *pKV, KVColumnFamily *pKeyCF, KVColumnFamily *pExpCF
){
  if( pKeyCF || pExpCF ){
    int callerTrans = (pKV->inTrans == 2);
    int rc = SQLITE_OK;
    if( !callerTrans ){
      if( pKV->inTrans == 1 ){
        kvstoreInvalidateReadCursors(pKV);
        kvstoreBtreeCommit(pKV); pKV->inTrans = 0;
      }
      rc = sqlite3BtreeBeginTrans(pKV->pBt, 1, 0);
      if( rc == SQLITE_OK ) pKV->inTrans = 2;
    }
    if( rc == SQLITE_OK && pKeyCF ){
      rc = sqlite3BtreeClearTable(pKV->pBt, pKeyCF->iTable, NULL);
    }
    if( rc == SQLITE_OK && pExpCF ){
      rc = sqlite3BtreeClearTable(pKV->pBt, pExpCF->iTable, NULL);
    }
    if( !callerTrans && pKV->inTrans == 2 ){
      if( rc == SQLITE_OK ) kvstoreBtreeCommit(pKV);   /* rolls back on failure */
      else kvstoreBtreeRollback(pKV);
      pKV->inTrans = 0;
    }
    if( !callerTrans ) kvstoreRestorePersistentRead(pKV);
  }
  if( pKeyCF ) kvstoreFreeCFStruct(pKeyCF);
  if( pExpCF ) kvstoreFreeCFStruct(pExpCF);
}

/*
** Commit the current transaction.
*/
int kvstore_commit(KVStore *pKV){
  int rc;

  if( pKV == NULL ){
    return KVSTORE_ERROR;
  }

  KV_ENTER(pKV);

  if( pKV->closing ){
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  if( !pKV->inTrans ){
    kvstoreSetError(pKV, "no active transaction to commit");
    kvstoreReleaseTxnHold(pKV);   /* never leave the handle locked */
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  /* Ending a read transaction: close the cached read cursors first, as
  ** kvstore_begin does.  An open cursor keeps SQLite's read transaction --
  ** and its old snapshot -- alive under inTrans==0, and the next write
  ** transaction then fails (error 26, then KVSTORE_CORRUPT on the put). */
  if( pKV->inTrans==1 ) kvstoreInvalidateReadCursors(pKV);
  /* Not kvstoreBtreeCommit: on failure the caller keeps the transaction
  ** and may retry the commit or roll back. */
  rc = sqlite3BtreeCommit(pKV->pBt);
  if( rc != SQLITE_OK ) kvstoreMarkTtlStale(pKV);
  else{
    pKV->nRootUndo = 0;                 /* root moves are now permanent */
    kvstoreTtlCreateEnd(pKV, 0);        /* and so are new TTL index CFs */
  }
  if( rc == SQLITE_OK ){
    pKV->inTrans = 0;
    kvstoreAutoCheckpoint(pKV);
    /* Restore the persistent read transaction so that subsequent get/exists
    ** calls avoid per-call BeginTrans/Commit overhead. */
    kvstoreRestorePersistentRead(pKV);
  }else{
    kvstoreCheckCorruption(pKV, rc);
    kvstoreSetError(pKV, "failed to commit transaction: error %d", rc);
  }

  kvstoreReleaseTxnHold(pKV);   /* no-op if the commit failed (still open) */
  KV_LEAVE(pKV);
  return rc;
}

/*
** Rollback the current transaction.
*/
int kvstore_rollback(KVStore *pKV){
  int rc;

  if( pKV == NULL ){
    return KVSTORE_ERROR;
  }

  KV_ENTER(pKV);

  if( pKV->closing ){
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  if( !pKV->inTrans ){
    kvstoreReleaseTxnHold(pKV);
    KV_LEAVE(pKV);
    return KVSTORE_OK; /* No transaction to rollback */
  }

  rc = kvstoreBtreeRollback(pKV);
  pKV->inTrans = 0;

  if( rc != SQLITE_OK ){
    kvstoreCheckCorruption(pKV, rc);
    kvstoreSetError(pKV, "failed to rollback transaction: error %d", rc);
  }

  /* Restore the persistent read transaction after rollback. */
  if( !pKV->closing ){
    kvstoreRestorePersistentRead(pKV);
  }

  kvstoreReleaseTxnHold(pKV);
  KV_LEAVE(pKV);
  return rc;
}

/*
** Run a WAL checkpoint on the database.
*/
int kvstore_checkpoint(KVStore *pKV, int mode, int *pnLog, int *pnCkpt){
  int rc;
  if( pKV == NULL ) return KVSTORE_ERROR;

  KV_ENTER(pKV);

  if( pKV->closing ){
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  if( pKV->inTrans == 2 ){
    kvstoreSetError(pKV, "commit or rollback the write transaction first");
    KV_LEAVE(pKV);
    return KVSTORE_BUSY;
  }

  if( pnLog  ) *pnLog  = 0;
  if( pnCkpt ) *pnCkpt = 0;

  /* Release the persistent read transaction — sqlite3BtreeCheckpoint
  ** requires TRANS_NONE (returns SQLITE_LOCKED otherwise). */
  if( pKV->inTrans == 1 ){
    kvstoreInvalidateReadCursors(pKV);
    kvstoreBtreeCommit(pKV);
    pKV->inTrans = 0;
  }

#ifndef SQLITE_OMIT_WAL
  rc = sqlite3BtreeCheckpoint(pKV->pBt, mode, pnLog, pnCkpt);
#else
  rc = SQLITE_OK;
#endif
  if( rc == SQLITE_OK ) pKV->stats.nCheckpoints++;

  /* Restore the persistent read transaction. */
  kvstoreRestorePersistentRead(pKV);

  if( rc != SQLITE_OK ){
    kvstoreSetError(pKV, "checkpoint failed: error %d", rc);
  }

  KV_LEAVE(pKV);
  return rc;
}

/* Forward declarations for functions defined later in this file. */
static int kvstore_cf_put_internal(
  KVColumnFamily *pCF,
  const void *pKey, int nKey,
  const void *pValue, int nValue
);

/* ======================================================================
** Raw btree helpers.
** These operate directly on a btree table (iTable) without acquiring any
** mutexes or managing transactions.  The caller MUST:
**   - hold pKV->pMutex
**   - be in the correct transaction state (write for put/delete, read for get)
**
** They are used exclusively by TTL internals to perform TTL CF writes
** within the same transaction as the data CF write.
** ====================================================================== */

/*
** Raw btree put: insert/overwrite (pKey,nKey) → (pVal,nVal) in table iTable.
** Uses BLOBKEY encoding.  Does not increment stats.
*/
static int kvstoreRawBtreePut(
  KVStore *pKV, int iTable,
  const void *pKey, int nKey,
  const void *pVal, int nVal
){
  BtCursor *pCur = kvstoreAllocCursor();
  if( !pCur ) return SQLITE_NOMEM;

  int rc = sqlite3BtreeCursor(pKV->pBt, iTable, 1, pKV->pKeyInfo, pCur);
  if( rc != SQLITE_OK ){ kvstoreFreeCursor(pCur); return rc; }

  /* Encode (and, for an encrypted store, encrypt straight into) the blob. */
  unsigned char stackBuf[512];
  unsigned char *pEncoded;
  int nEncoded = kvstoreEncodeBlobEnc(pKey, nKey, pVal, nVal,
                                      pKV->bEncrypted ? pKV->aEncKey : NULL,
                                      stackBuf, (int)sizeof(stackBuf), &pEncoded);
  if( nEncoded < 0 ){
    kvstoreFreeCursor(pCur);
    return nEncoded == -1 ? SQLITE_NOMEM : KVSTORE_ERROR;
  }

  BtreePayload payload;
  memset(&payload, 0, sizeof(payload));
  payload.pKey = pEncoded;
  payload.nKey = nEncoded;
  rc = sqlite3BtreeInsert(pCur, &payload, 0, 0);

  if( pEncoded != stackBuf ) sqlite3_free(pEncoded);
  kvstoreFreeCursor(pCur);
  return rc;
}

/*
** Raw btree delete: remove the entry with the given key from table iTable.
** Returns KVSTORE_NOTFOUND if not present (not an error for TTL cleanup).
*/
static int kvstoreRawBtreeDelete(
  KVStore *pKV, int iTable,
  const void *pKey, int nKey
){
  BtCursor *pCur = kvstoreAllocCursor();
  if( !pCur ) return SQLITE_NOMEM;

  int rc = sqlite3BtreeCursor(pKV->pBt, iTable, 1, pKV->pKeyInfo, pCur);
  if( rc != SQLITE_OK ){ kvstoreFreeCursor(pCur); return rc; }

  int found = 0;
  rc = kvstoreSeekKey(pCur, pKV->pKeyInfo, pKey, nKey, &found);
  if( rc == SQLITE_OK && found ){
    rc = sqlite3BtreeDelete(pCur, 0);
  } else if( rc == SQLITE_OK && !found ){
    rc = KVSTORE_NOTFOUND;
  }

  kvstoreFreeCursor(pCur);
  return rc;
}

/*
** Raw btree get: read the value for key from table iTable.
** On success *ppVal / *pnVal are set; caller must sqlite3_free(*ppVal).
** Returns KVSTORE_NOTFOUND if not present.
** Caller must be in at least a read transaction.
*/
static int kvstoreRawBtreeGet(
  KVStore *pKV, int iTable,
  const void *pKey, int nKey,
  void **ppVal, int *pnVal
){
  BtCursor *pCur = kvstoreAllocCursor();
  if( !pCur ) return SQLITE_NOMEM;

  int rc = sqlite3BtreeCursor(pKV->pBt, iTable, 0, pKV->pKeyInfo, pCur);
  if( rc != SQLITE_OK ){ kvstoreFreeCursor(pCur); return rc; }

  int found = 0;
  rc = kvstoreSeekKey(pCur, pKV->pKeyInfo, pKey, nKey, &found);
  if( rc != SQLITE_OK || !found ){
    kvstoreFreeCursor(pCur);
    return (rc == SQLITE_OK) ? KVSTORE_NOTFOUND : rc;
  }

  u32 payloadSz = kvstorePayloadSize(pCur);
  unsigned char hdr[4];
  rc = sqlite3BtreePayload(pCur, 0, 4, hdr);
  if( rc != SQLITE_OK ){ kvstoreFreeCursor(pCur); return rc; }

  int storedKeyLen = kvstoreGetLen(hdr);
  int valueLen = (int)payloadSz - 4 - storedKeyLen;
  if( storedKeyLen < 0 || valueLen < 0 ){ kvstoreFreeCursor(pCur); return KVSTORE_CORRUPT; }

  void *pValue = NULL;
  if( valueLen > 0 ){
    pValue = sqlite3Malloc(valueLen);
    if( !pValue ){ kvstoreFreeCursor(pCur); return SQLITE_NOMEM; }
    rc = sqlite3BtreePayload(pCur, 4 + storedKeyLen, valueLen, pValue);
    if( rc != SQLITE_OK ){
      sqlite3_free(pValue);
      kvstoreFreeCursor(pCur);
      return rc;
    }
  }

  kvstoreFreeCursor(pCur);

  /* Decrypt value if the store is encrypted */
  if( pKV->bEncrypted && pValue && valueLen > 0 ){
    if( valueLen < SNKV_ENC_OVERHEAD ){
      sqlite3_free(pValue);
      return KVSTORE_CORRUPT;
    }
    int nPlain = kvstoreEncDecryptInPlace((uint8_t *)pValue, pKV->aEncKey, valueLen);
    if( nPlain < 0 ){
      sqlite3_free(pValue);
      return KVSTORE_AUTH_FAILED;
    }
    valueLen = nPlain;
  }

  *ppVal = pValue;
  *pnVal = valueLen;
  return SQLITE_OK;
}

/*
** Raw btree existence check: is (pKey, nKey) present in table iTable?
** Seeks only — never reads (or decrypts) the value, so it costs the same
** however large the stored value is.  Sets *pFound to 1 or 0.
** Caller must hold pKV->pMutex and be in at least a read transaction.
*/
static int kvstoreRawBtreeExists(
  KVStore *pKV, int iTable,
  const void *pKey, int nKey,
  int *pFound
){
  *pFound = 0;
  BtCursor *pCur = kvstoreAllocCursor();
  if( !pCur ) return SQLITE_NOMEM;

  int rc = sqlite3BtreeCursor(pKV->pBt, iTable, 0, pKV->pKeyInfo, pCur);
  if( rc == SQLITE_OK ){
    rc = kvstoreSeekKey(pCur, pKV->pKeyInfo, pKey, nKey, pFound);
  }
  kvstoreFreeCursor(pCur);
  return rc;
}

/*
** Plain variants of the raw btree helpers that bypass encryption entirely.
** Used exclusively for TTL index CFs (__snkv_ttl_k__ / __snkv_ttl_e__).
** TTL values are expiry timestamps — non-sensitive metadata that does not
** need to be encrypted even when the store is encrypted.
** The caller MUST hold pKV->pMutex and be in the correct transaction state.
*/
static int kvstoreRawBtreePutPlain(
  KVStore *pKV, int iTable,
  const void *pKey, int nKey,
  const void *pVal, int nVal
){
  int bSaved = pKV->bEncrypted;
  pKV->bEncrypted = 0;
  int rc = kvstoreRawBtreePut(pKV, iTable, pKey, nKey, pVal, nVal);
  pKV->bEncrypted = bSaved;
  return rc;
}

static int kvstoreRawBtreeGetPlain(
  KVStore *pKV, int iTable,
  const void *pKey, int nKey,
  void **ppVal, int *pnVal
){
  int bSaved = pKV->bEncrypted;
  pKV->bEncrypted = 0;
  int rc = kvstoreRawBtreeGet(pKV, iTable, pKey, nKey, ppVal, pnVal);
  pKV->bEncrypted = bSaved;
  return rc;
}

/* ======================================================================
** Internal CF open: open an existing CF by name without public-API
** restrictions (accepts names starting with "__").
** Caller must hold pKV->pMutex.  Uses the existing transaction.
** ====================================================================== */
static int kvstoreCfOpenInternal(
  KVStore *pKV,
  const char *zName,
  KVColumnFamily **ppCF
){
  int rc;
  BtCursor *pCur = NULL;
  int autoTrans = 0;
  i64 nNameLen = (i64)strlen(zName);
  int iTable;

  *ppCF = NULL;

  if( !pKV->inTrans ){
    rc = sqlite3BtreeBeginTrans(pKV->pBt, 0, 0);
    if( rc != SQLITE_OK ) return rc;
    autoTrans = 1;
    pKV->inTrans = 1;
  }

  pCur = kvstoreAllocCursor();
  if( !pCur ){
    if( autoTrans ){ kvstoreBtreeRollback(pKV); pKV->inTrans = 0; }
    return SQLITE_NOMEM;
  }
  rc = sqlite3BtreeCursor(pKV->pBt, pKV->iMetaTable, 0, 0, pCur);
  if( rc != SQLITE_OK ){
    kvstoreFreeCursor(pCur);
    if( autoTrans ){ kvstoreBtreeRollback(pKV); pKV->inTrans = 0; }
    return rc;
  }

  int found = 0;
  i64 foundRowid = 0;
  rc = kvstoreMetaSeekKey(pCur, zName, (int)nNameLen, &found, &foundRowid);
  if( rc != SQLITE_OK || !found ){
    kvstoreFreeCursor(pCur);
    if( autoTrans ){ kvstoreBtreeCommit(pKV); pKV->inTrans = 0; }
    return (rc == SQLITE_OK) ? KVSTORE_NOTFOUND : rc;
  }

  int res = 0;
  rc = sqlite3BtreeTableMoveto(pCur, foundRowid, 0, &res);
  if( rc != SQLITE_OK || res != 0 ){
    kvstoreFreeCursor(pCur);
    if( autoTrans ){ kvstoreBtreeCommit(pKV); pKV->inTrans = 0; }
    return KVSTORE_CORRUPT;
  }

  u32 payloadSz = kvstorePayloadSize(pCur);
  if( (int)payloadSz < 4 + (int)nNameLen + 4 ){
    kvstoreFreeCursor(pCur);
    if( autoTrans ){ kvstoreBtreeCommit(pKV); pKV->inTrans = 0; }
    return KVSTORE_CORRUPT;
  }

  unsigned char tableRootBytes[4];
  rc = sqlite3BtreePayload(pCur, 4 + (int)nNameLen, 4, tableRootBytes);
  kvstoreFreeCursor(pCur);
  if( autoTrans ){ kvstoreBtreeCommit(pKV); pKV->inTrans = 0; }
  if( rc != SQLITE_OK ) return rc;

  iTable = kvstoreGetLen(tableRootBytes);

  KVColumnFamily *pCF = (KVColumnFamily*)sqlite3MallocZero(sizeof(KVColumnFamily));
  if( !pCF ) return KVSTORE_NOMEM;

  char *zNameCopy = sqliteStrDup(zName);
  if( !zNameCopy ){ sqlite3_free(pCF); return KVSTORE_NOMEM; }

  pCF->pKV     = pKV;
  pCF->zName   = zNameCopy;
  pCF->iTable  = iTable;
  pCF->refCount = 1;

  *ppCF = pCF;
  return KVSTORE_OK;
}

/* ======================================================================
** kvstoreCreateOrOpenHiddenCF — open or create a hidden CF by name.
**
** Caller MUST hold pKV->pMutex and MUST be in a write transaction
** (pKV->inTrans == 2) because creation modifies the metadata table.
**
** Returns KVSTORE_OK and sets *ppCF on success.
** ====================================================================== */
int kvstoreCreateOrOpenHiddenCF(
  KVStore *pKV,
  const char *zName,
  KVColumnFamily **ppCF
){
  /* Try to open an already-existing CF (e.g. from a previous session). */
  KVColumnFamily *pCF = NULL;
  int rc = kvstoreCfOpenInternal(pKV, zName, &pCF);
  if( rc == KVSTORE_OK ){ *ppCF = pCF; return KVSTORE_OK; }
  if( rc != KVSTORE_NOTFOUND ) return rc;  /* real I/O error */

  /* Not found — create it within the caller's write transaction. */
  Pgno pgno = 0;
  rc = sqlite3BtreeCreateTable(pKV->pBt, &pgno, BTREE_BLOBKEY);
  if( rc != SQLITE_OK ) return rc;

  int nNameLen = (int)strlen(zName);
  int iTable   = (int)pgno;
  unsigned char tableRootBytes[4];
  tableRootBytes[0] = (iTable >> 24) & 0xFF;
  tableRootBytes[1] = (iTable >> 16) & 0xFF;
  tableRootBytes[2] = (iTable >>  8) & 0xFF;
  tableRootBytes[3] = iTable & 0xFF;

  unsigned char metaStack[320];
  unsigned char *pEncoded;
  int nEncoded = kvstoreEncodeBlob(zName, nNameLen, tableRootBytes, 4,
                                   metaStack, (int)sizeof(metaStack), &pEncoded);
  if( nEncoded < 0 ) return KVSTORE_NOMEM;

  BtCursor *pCur = kvstoreAllocCursor();
  if( !pCur ){
    if( pEncoded != metaStack ) sqlite3_free(pEncoded);
    return KVSTORE_NOMEM;
  }
  rc = sqlite3BtreeCursor(pKV->pBt, pKV->iMetaTable, 1, 0, pCur);
  if( rc == SQLITE_OK ){
    i64 slot;
    rc = kvstoreMetaFindSlot(pCur, zName, nNameLen, &slot);
    if( rc == SQLITE_OK ){
      BtreePayload payload;
      memset(&payload, 0, sizeof(payload));
      payload.nKey  = slot;
      payload.pData = pEncoded;
      payload.nData = nEncoded;
      rc = sqlite3BtreeInsert(pCur, &payload, 0, 0);
    }
  }
  if( pEncoded != metaStack ) sqlite3_free(pEncoded);
  kvstoreFreeCursor(pCur);
  if( rc != SQLITE_OK ) return rc;

  u32 cfCount = 0;
  sqlite3BtreeGetMeta(pKV->pBt, META_CF_COUNT, &cfCount);
  cfCount++;
  sqlite3BtreeUpdateMeta(pKV->pBt, META_CF_COUNT, cfCount);

  /* Build CF struct. */
  pCF = (KVColumnFamily*)sqlite3MallocZero(sizeof(KVColumnFamily));
  if( !pCF ) return KVSTORE_NOMEM;

  char *zNameCopy = sqliteStrDup(zName);
  if( !zNameCopy ){ sqlite3_free(pCF); return KVSTORE_NOMEM; }

  pCF->pKV      = pKV;
  pCF->zName    = zNameCopy;
  pCF->iTable   = iTable;
  pCF->refCount = 1;

  *ppCF = pCF;
  return KVSTORE_OK;
}

/*
** Open or create an internal CF, managing the write transaction internally.
** For use by subsystems (vector store) that need reserved-name CFs.
*/
int kvstoreGetOrCreateInternalCF(KVStore *pKV, const char *zName, KVColumnFamily **ppCF){
  KV_ENTER(pKV);
  int rc = kvstoreCfOpenInternal(pKV, zName, ppCF);
  if( rc != KVSTORE_NOTFOUND ){
    /* Register like a user handle so that kvstore_close frees it, rollbacks
    ** mark it stale, and a drop that moves its root page re-points it.
    ** kvstore_cf_close unregisters it. */
    if( rc == KVSTORE_OK && kvstoreRegisterCF(pKV, *ppCF) != KVSTORE_OK ){
      kvstoreFreeCFStruct(*ppCF); *ppCF = NULL; rc = KVSTORE_NOMEM;
    }
    KV_LEAVE(pKV);
    return rc;
  }
  if( pKV->inTrans == 2 ){
    /* The caller owns a write transaction: create the CF inside it.
    ** Committing here would commit the caller's work behind their back. */
    rc = kvstoreCreateOrOpenHiddenCF(pKV, zName, ppCF);
    if( rc == KVSTORE_OK && kvstoreRegisterCF(pKV, *ppCF) != KVSTORE_OK ){
      kvstoreFreeCFStruct(*ppCF); *ppCF = NULL; rc = KVSTORE_NOMEM;
    }
    KV_LEAVE(pKV);
    return rc;
  }
  if( pKV->inTrans == 1 ){
    kvstoreInvalidateReadCursors(pKV);
    kvstoreBtreeCommit(pKV); pKV->inTrans = 0;
  }
  rc = sqlite3BtreeBeginTrans(pKV->pBt, 1, 0);
  if( rc != SQLITE_OK ){
    kvstoreRestorePersistentRead(pKV);
    KV_LEAVE(pKV);
    return rc;
  }
  pKV->inTrans = 2;
  rc = kvstoreCreateOrOpenHiddenCF(pKV, zName, ppCF);
  if( rc == KVSTORE_OK ){
    rc = kvstoreBtreeCommit(pKV); pKV->inTrans = 0;
    if( rc == SQLITE_OK && kvstoreRegisterCF(pKV, *ppCF) != KVSTORE_OK ){
      /* Committed, but the handle cannot be tracked: drop the handle (the
      ** CF exists and the next open will find it). */
      kvstoreFreeCFStruct(*ppCF); *ppCF = NULL; rc = KVSTORE_NOMEM;
    }else if( rc != SQLITE_OK ){
      /* The table was not committed: the handle would point at nothing. */
      kvstoreFreeCFStruct(*ppCF);
      *ppCF = NULL;
    }
  }else{
    kvstoreBtreeRollback(pKV); pKV->inTrans = 0;
  }
  if( sqlite3BtreeBeginTrans(pKV->pBt, 0, 0)==SQLITE_OK ) pKV->inTrans = 1;
  KV_LEAVE(pKV);
  return rc;
}

/*
** Open an internal CF only if it already exists (KVSTORE_NOTFOUND if not).
** For subsystems (vector store) whose reserved-name CFs are created lazily:
** kvstore_cf_open rejects reserved names.  The handle is registered; close
** it with kvstore_cf_close.
*/
int kvstoreOpenInternalCF(KVStore *pKV, const char *zName, KVColumnFamily **ppCF){
  if( !pKV || !zName || !ppCF ) return KVSTORE_ERROR;
  KV_ENTER(pKV);
  int rc = kvstoreCfOpenInternal(pKV, zName, ppCF);
  if( rc == KVSTORE_OK && kvstoreRegisterCF(pKV, *ppCF) != KVSTORE_OK ){
    kvstoreFreeCFStruct(*ppCF); *ppCF = NULL; rc = KVSTORE_NOMEM;
  }
  KV_LEAVE(pKV);
  return rc;
}

/*
** Rename a hidden CF in the metadata table, managing its own transaction.
** Tombstones the old entry and writes a new entry with the same B-tree root.
** Returns KVSTORE_OK (no-op) if the old CF does not exist.
*/
int kvstoreRenameHiddenCF(KVStore *pKV, const char *zOld, const char *zNew){
  int nOld = (int)strlen(zOld);
  int nNew = (int)strlen(zNew);
  BtCursor *pCur = NULL;

  KV_ENTER(pKV);

  /* Check old CF exists and get its root page */
  KVColumnFamily *pProbe = NULL;
  int rc = kvstoreCfOpenInternal(pKV, zOld, &pProbe);
  if( rc == KVSTORE_NOTFOUND ){ KV_LEAVE(pKV); return KVSTORE_OK; }
  if( rc != KVSTORE_OK ){ KV_LEAVE(pKV); return rc; }
  int iTable = pProbe->iTable;
  kvstoreFreeCFStruct(pProbe);

  /* Open write transaction */
  if( pKV->inTrans == 1 ){
    kvstoreInvalidateReadCursors(pKV);
    kvstoreBtreeCommit(pKV); pKV->inTrans = 0;
  }
  rc = sqlite3BtreeBeginTrans(pKV->pBt, 1, 0);
  if( rc != SQLITE_OK ){
    kvstoreRestorePersistentRead(pKV);
    KV_LEAVE(pKV);
    return rc;
  }
  pKV->inTrans = 2;

  pCur = kvstoreAllocCursor();
  if( !pCur ){ rc = KVSTORE_NOMEM; goto rename_fail; }
  rc = sqlite3BtreeCursor(pKV->pBt, pKV->iMetaTable, 1, 0, pCur);
  if( rc != SQLITE_OK ) goto rename_fail;

  /* Tombstone old entry */
  int found = 0; i64 foundRowid = 0;
  rc = kvstoreMetaSeekKey(pCur, zOld, nOld, &found, &foundRowid);
  if( rc != SQLITE_OK ) goto rename_fail;
  if( found ){
    int res = 0;
    rc = sqlite3BtreeTableMoveto(pCur, foundRowid, 0, &res);
    if( rc != SQLITE_OK || res != 0 ) goto rename_fail;
    rc = kvstoreMetaWriteTombstone(pCur, foundRowid);
    if( rc != SQLITE_OK ) goto rename_fail;
  }

  /* Write new entry with same root page */
  {
    unsigned char rootBytes[4];
    rootBytes[0] = (iTable >> 24) & 0xFF;
    rootBytes[1] = (iTable >> 16) & 0xFF;
    rootBytes[2] = (iTable >>  8) & 0xFF;
    rootBytes[3] =  iTable        & 0xFF;
    unsigned char stackBuf[280];
    unsigned char *pEncoded = NULL;
    int nEncoded = kvstoreEncodeBlob(zNew, nNew, rootBytes, 4,
                                     stackBuf, (int)sizeof(stackBuf), &pEncoded);
    if( nEncoded < 0 ){ rc = KVSTORE_NOMEM; goto rename_fail; }
    i64 newSlot = 0;
    rc = kvstoreMetaFindSlot(pCur, zNew, nNew, &newSlot);
    if( rc == SQLITE_OK ){
      BtreePayload payload;
      memset(&payload, 0, sizeof(payload));
      payload.nKey  = newSlot;
      payload.pData = pEncoded;
      payload.nData = nEncoded;
      rc = sqlite3BtreeInsert(pCur, &payload, 0, 0);
    }
    if( pEncoded != stackBuf ) sqlite3_free(pEncoded);
    if( rc != SQLITE_OK ) goto rename_fail;
  }

  kvstoreFreeCursor(pCur);
  rc = kvstoreBtreeCommit(pKV); pKV->inTrans = 0;   /* rolls back on failure */
  if( sqlite3BtreeBeginTrans(pKV->pBt, 0, 0)==SQLITE_OK ) pKV->inTrans = 1;
  KV_LEAVE(pKV);
  return rc;   /* a failed commit is not a rename */

rename_fail:
  if( pCur ) kvstoreFreeCursor(pCur);
  kvstoreBtreeRollback(pKV); pKV->inTrans = 0;
  if( sqlite3BtreeBeginTrans(pKV->pBt, 0, 0)==SQLITE_OK ) pKV->inTrans = 1;
  KV_LEAVE(pKV);
  return rc;
}

/* ======================================================================
** kvstoreGetOrCreateTtlCFs — get (or lazily create) both TTL index CFs
** for a user column family.
**
** Caller MUST hold pKV->pMutex and MUST be in a write
** transaction (pKV->inTrans == 2).
**
** On success sets pCF->hasTtl = 1 and fills pCF->pTtlKeyCF /
** pCF->pTtlExpiryCF.  Returns KVSTORE_OK.
** ====================================================================== */
static int kvstoreGetOrCreateTtlCFs(KVColumnFamily *pCF){
  if( pCF->hasTtl ) return KVSTORE_OK;
  KVStore *pKV = pCF->pKV;

  char zKeyName[SNKV_TTL_NAME_BUFLEN];
  char zExpName[SNKV_TTL_NAME_BUFLEN];
  snprintf(zKeyName, SNKV_TTL_NAME_BUFLEN, "%s%s", SNKV_TTL_KEY_PREFIX, pCF->zName);
  snprintf(zExpName, SNKV_TTL_NAME_BUFLEN, "%s%s", SNKV_TTL_EXP_PREFIX, pCF->zName);

  /* Do the index CFs exist yet?  If this transaction creates them, a
  ** rollback must drop them from this handle (kvstoreUndoTtlCreate). */
  int existed = 0;
  {
    KVColumnFamily *pProbe = NULL;
    if( kvstoreCfOpenInternal(pKV, zKeyName, &pProbe) == KVSTORE_OK ){
      existed = 1;
      kvstoreFreeCFStruct(pProbe);
    }
  }

  KVColumnFamily *pKeyCF = NULL, *pExpCF = NULL;
  int rc = kvstoreCreateOrOpenHiddenCF(pKV, zKeyName, &pKeyCF);
  if( rc != KVSTORE_OK ) return rc;

  rc = kvstoreCreateOrOpenHiddenCF(pKV, zExpName, &pExpCF);
  if( rc != KVSTORE_OK ){
    kvstoreFreeCFStruct(pKeyCF);
    return rc;
  }

  pCF->pTtlKeyCF    = pKeyCF;
  pCF->pTtlExpiryCF = pExpCF;
  pCF->hasTtl       = 1;
  pCF->ttlNewInTxn  = !existed;
  return KVSTORE_OK;
}
static int kvstore_cf_get_internal(
  KVColumnFamily *pCF,
  const void *pKey, int nKey,
  void **ppValue, int *pnValue
);
static int kvstore_cf_delete_internal(
  KVColumnFamily *pCF,
  const void *pKey, int nKey
);
static int kvstore_cf_exists_internal(
  KVColumnFamily *pCF,
  const void *pKey, int nKey,
  int *pExists
);

/*
** Default CF operations (wrappers)
*/
int kvstore_put(KVStore *pKV, const void *pKey, int nKey,
                const void *pValue, int nValue){
  if( !pKV || !pKV->pDefaultCF ) return KVSTORE_ERROR;
  return kvstore_cf_put_internal(pKV->pDefaultCF, pKey, nKey, pValue, nValue);
}

int kvstore_get(KVStore *pKV, const void *pKey, int nKey,
                void **ppValue, int *pnValue){
  if( !pKV || !pKV->pDefaultCF ) return KVSTORE_ERROR;
  return kvstore_cf_get_internal(pKV->pDefaultCF, pKey, nKey, ppValue, pnValue);
}

int kvstore_delete(KVStore *pKV, const void *pKey, int nKey){
  if( !pKV || !pKV->pDefaultCF ) return KVSTORE_ERROR;
  return kvstore_cf_delete_internal(pKV->pDefaultCF, pKey, nKey);
}

int kvstore_exists(KVStore *pKV, const void *pKey, int nKey, int *pExists){
  if( !pKV || !pKV->pDefaultCF ) return KVSTORE_ERROR;
  return kvstore_cf_exists_internal(pKV->pDefaultCF, pKey, nKey, pExists);
}

/*
** Get default column family
*/
int kvstore_cf_get_default(KVStore *pKV, KVColumnFamily **ppCF){
  if( !pKV || !ppCF ){
    return KVSTORE_ERROR;
  }

  KV_ENTER(pKV);

  if( pKV->closing ){
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  if( !pKV->pDefaultCF ){
    kvstoreSetError(pKV, "default column family not initialized");
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  pKV->pDefaultCF->refCount++;
  *ppCF = pKV->pDefaultCF;

  KV_LEAVE(pKV);
  return KVSTORE_OK;
}

/*
** Create a new column family
*/
/*
** Count the user-created column families in the metadata table: every live
** row whose name does not start with "__" or "_snkv_" (the reserved prefixes
** used by TTL, auth and vector-store CFs).  Tombstones (name length 0) are
** skipped.  The default CF has no metadata row and is not counted.
** Caller holds pKV->pMutex and at least a read transaction.
*/
static int kvstoreCountUserCFs(KVStore *pKV, int *pnCF){
  int n = 0;
  BtCursor *pCur = kvstoreAllocCursor();
  if( !pCur ) return SQLITE_NOMEM;
  int rc = sqlite3BtreeCursor(pKV->pBt, pKV->iMetaTable, 0, 0, pCur);
  if( rc != SQLITE_OK ){ kvstoreFreeCursor(pCur); return rc; }

  int res = 0;
  rc = sqlite3BtreeFirst(pCur, &res);
  while( rc == SQLITE_OK && !res ){
    u32 payloadSz = kvstorePayloadSize(pCur);
    if( payloadSz >= 8 ){
      unsigned char buf[10];
      int nRead = payloadSz < sizeof(buf) ? (int)payloadSz : (int)sizeof(buf);
      rc = sqlite3BtreePayload(pCur, 0, (u32)nRead, buf);
      if( rc != SQLITE_OK ) break;
      int nameLen = kvstoreGetLen(buf);
      const unsigned char *z = buf + 4;
      int nZ = nRead - 4;
      int reserved = (nameLen >= 2 && nZ >= 2 && z[0]=='_' && z[1]=='_')
                  || (nameLen >= 6 && nZ >= 6 && memcmp(z, "_snkv_", 6)==0);
      if( nameLen > 0 && !reserved ) n++;
    }
    rc = sqlite3BtreeNext(pCur, 0);
  }
  if( rc == SQLITE_DONE ) rc = SQLITE_OK;
  kvstoreFreeCursor(pCur);
  *pnCF = n;
  return rc;
}

int kvstore_cf_create(KVStore *pKV, const char *zName, KVColumnFamily **ppCF){
  int rc;
  BtCursor *pCur = NULL;
  KVColumnFamily *pCF = NULL;
  int autoTrans = 0;
  Pgno pgno;
  u32 cfCount;
  i64 nNameLen;
  char *zNameCopy = NULL;

  if( !pKV || !zName || !ppCF ){
    if( pKV ) kvstoreSetError(pKV, "invalid parameters to cf_create");
    return KVSTORE_ERROR;
  }

  *ppCF = NULL;

  nNameLen = strlen(zName);
  if( nNameLen == 0 || nNameLen > KVSTORE_MAX_CF_NAME ){
    KV_ENTER(pKV);
    kvstoreSetError(pKV, "invalid column family name length");
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  /* Names starting with "__" or "_snkv_" are reserved for internal use. */
  if( (nNameLen >= 2 && zName[0]=='_' && zName[1]=='_') ||
      strncmp(zName, "_snkv_", 6)==0 ){
    KV_ENTER(pKV);
    kvstoreSetError(pKV, "column family names starting with \"__\" or \"_snkv_\" are reserved");
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  /* Check if default CF */
  if( strcmp(zName, DEFAULT_CF_NAME) == 0 ){
    return kvstore_cf_get_default(pKV, ppCF);
  }

  KV_ENTER(pKV);

  if( pKV->closing ){
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  /* Start write transaction (release persistent read first if active). */
  if( pKV->inTrans != 2 ){
    if( pKV->inTrans == 1 ){
      kvstoreInvalidateReadCursors(pKV);
      kvstoreBtreeCommit(pKV);
      pKV->inTrans = 0;
    }
    rc = sqlite3BtreeBeginTrans(pKV->pBt, 1, 0);
    if( rc != SQLITE_OK ){
      KV_LEAVE(pKV);
      return rc;
    }
    autoTrans = 1;
    pKV->inTrans = 2;
  }

  /* Check if CF already exists – search metadata table */
  pCur = kvstoreAllocCursor();
  if( !pCur ){
    if( autoTrans ){ kvstoreBtreeRollback(pKV); pKV->inTrans = 0; }
    KV_LEAVE(pKV);
    return SQLITE_NOMEM;
  }
  rc = sqlite3BtreeCursor(pKV->pBt, pKV->iMetaTable, 0, 0, pCur);
  if( rc != SQLITE_OK ){
    kvstoreFreeCursor(pCur);
    if( autoTrans ){ kvstoreBtreeRollback(pKV); pKV->inTrans = 0; }
    KV_LEAVE(pKV);
    return rc;
  }

  int found = 0;
  rc = kvstoreMetaSeekKey(pCur, zName, (int)nNameLen, &found, NULL);
  kvstoreFreeCursor(pCur);
  pCur = NULL;

  if( rc != SQLITE_OK ){
    if( autoTrans ){ kvstoreBtreeRollback(pKV); pKV->inTrans = 0; }
    KV_LEAVE(pKV);
    return rc;
  }
  if( found ){
    if( autoTrans ){ kvstoreBtreeCommit(pKV); pKV->inTrans = 0; }
    kvstoreSetError(pKV, "column family already exists: %s", zName);
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  /* Enforce KVSTORE_MAX_COLUMN_FAMILIES (the default CF counts as one). */
  {
    int nUser = 0;
    rc = kvstoreCountUserCFs(pKV, &nUser);
    if( rc == SQLITE_OK && nUser + 1 >= KVSTORE_MAX_COLUMN_FAMILIES ){
      kvstoreSetError(pKV, "too many column families (max %d, including "
                           "the default)", KVSTORE_MAX_COLUMN_FAMILIES);
      rc = KVSTORE_ERROR;
    }
    if( rc != SQLITE_OK ){
      if( autoTrans ){ kvstoreBtreeRollback(pKV); pKV->inTrans = 0;
                       kvstoreRestorePersistentRead(pKV); }
      KV_LEAVE(pKV);
      return rc;
    }
  }

  /* Create new btree table for this CF (BLOBKEY) */
  rc = sqlite3BtreeCreateTable(pKV->pBt, &pgno, BTREE_BLOBKEY);
  if( rc != SQLITE_OK ){
    if( autoTrans ){ kvstoreBtreeRollback(pKV); pKV->inTrans = 0; }
    KV_LEAVE(pKV);
    return rc;
  }

  /* Store CF metadata in the metadata table.
  ** The metadata table is also INTKEY.  We hash the CF name to get
  ** a rowid and store [name_len | name | table_root (4 bytes BE)] as data.
  */
  {
    unsigned char tableRootBytes[4];
    int iTable = (int)pgno;
    tableRootBytes[0] = (iTable >> 24) & 0xFF;
    tableRootBytes[1] = (iTable >> 16) & 0xFF;
    tableRootBytes[2] = (iTable >>  8) & 0xFF;
    tableRootBytes[3] = iTable & 0xFF;

    unsigned char metaStack[320]; /* enough for max CF name (255) + 4 + 4 + header */
    unsigned char *pEncoded;
    int nEncoded = kvstoreEncodeBlob(zName, (int)nNameLen,
                                     tableRootBytes, 4,
                                     metaStack, (int)sizeof(metaStack),
                                     &pEncoded);
    if( nEncoded < 0 ){
      if( autoTrans ){ kvstoreBtreeRollback(pKV); pKV->inTrans = 0; }
      KV_LEAVE(pKV);
      return SQLITE_NOMEM;
    }

    pCur = kvstoreAllocCursor();
    if( !pCur ){
      if( pEncoded != metaStack ) sqlite3_free(pEncoded);
      if( autoTrans ){ kvstoreBtreeRollback(pKV); pKV->inTrans = 0; }
      KV_LEAVE(pKV);
      return SQLITE_NOMEM;
    }
    rc = sqlite3BtreeCursor(pKV->pBt, pKV->iMetaTable, 1, 0, pCur);
    if( rc != SQLITE_OK ){
      if( pEncoded != metaStack ) sqlite3_free(pEncoded);
      kvstoreFreeCursor(pCur);
      if( autoTrans ){ kvstoreBtreeRollback(pKV); pKV->inTrans = 0; }
      KV_LEAVE(pKV);
      return rc;
    }

    i64 slot;
    rc = kvstoreMetaFindSlot(pCur, zName, (int)nNameLen, &slot);
    if( rc != SQLITE_OK ){
      if( pEncoded != metaStack ) sqlite3_free(pEncoded);
      kvstoreFreeCursor(pCur);
      if( autoTrans ){ kvstoreBtreeRollback(pKV); pKV->inTrans = 0; }
      KV_LEAVE(pKV);
      return rc;
    }

    BtreePayload payload;
    memset(&payload, 0, sizeof(payload));
    payload.nKey  = slot;
    payload.pData = pEncoded;
    payload.nData = nEncoded;

    rc = sqlite3BtreeInsert(pCur, &payload, 0, 0);
    if( pEncoded != metaStack ) sqlite3_free(pEncoded);
    kvstoreFreeCursor(pCur);
    pCur = NULL;

    if( rc != SQLITE_OK ){
      if( autoTrans ){ kvstoreBtreeRollback(pKV); pKV->inTrans = 0; }
      KV_LEAVE(pKV);
      return rc;
    }
  }

  /* Update CF count */
  sqlite3BtreeGetMeta(pKV->pBt, META_CF_COUNT, &cfCount);
  cfCount++;
  sqlite3BtreeUpdateMeta(pKV->pBt, META_CF_COUNT, cfCount);

  /* Commit if we started the transaction, then restore persistent read. */
  if( autoTrans ){
    rc = kvstoreBtreeCommit(pKV);
    pKV->inTrans = 0;
    if( rc != SQLITE_OK ){
      KV_LEAVE(pKV);
      return rc;
    }
    if( sqlite3BtreeBeginTrans(pKV->pBt, 0, 0) == SQLITE_OK ){
      pKV->inTrans = 1;
    }
  }

  /* Create CF structure */
  pCF = (KVColumnFamily*)sqlite3MallocZero(sizeof(KVColumnFamily));
  if( !pCF ){
    KV_LEAVE(pKV);
    return KVSTORE_NOMEM;
  }

  zNameCopy = sqliteStrDup(zName);
  if( !zNameCopy ){
    sqlite3_free(pCF);
    KV_LEAVE(pKV);
    return KVSTORE_NOMEM;
  }

  pCF->pKV = pKV;
  pCF->zName = zNameCopy;
  pCF->iTable = (int)pgno;
  pCF->refCount = 1;


  if( kvstoreRegisterCF(pKV, pCF) != KVSTORE_OK ){
    kvstoreFreeCFStruct(pCF);
    kvstoreSetError(pKV, "out of memory registering column family handle");
    KV_LEAVE(pKV);
    return KVSTORE_NOMEM;
  }
  KV_LEAVE(pKV);

  *ppCF = pCF;
  return KVSTORE_OK;
}

/*
** Open existing column family
*/
int kvstore_cf_open(KVStore *pKV, const char *zName, KVColumnFamily **ppCF){
  int rc;
  BtCursor *pCur = NULL;
  KVColumnFamily *pCF = NULL;
  int autoTrans = 0;
  i64 nNameLen;
  int iTable;
  char *zNameCopy = NULL;

  if( !pKV || !zName || !ppCF ){
    if( pKV ){
      KV_ENTER(pKV);
      kvstoreSetError(pKV, "invalid parameters to cf_open");
      KV_LEAVE(pKV);
    }
    return KVSTORE_ERROR;
  }

  *ppCF = NULL;
  nNameLen = strlen(zName);

  /* Check if default CF */
  if( strcmp(zName, DEFAULT_CF_NAME) == 0 ){
    return kvstore_cf_get_default(pKV, ppCF);
  }

  /* Names starting with "__" or "_snkv_" are reserved for internal use. */
  if( (nNameLen >= 2 && zName[0]=='_' && zName[1]=='_') ||
      strncmp(zName, "_snkv_", 6)==0 ){
    KV_ENTER(pKV);
    kvstoreSetError(pKV, "column family names starting with \"__\" or \"_snkv_\" are reserved");
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  KV_ENTER(pKV);

  if( pKV->closing ){
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  /* Start read transaction if needed */
  if( !pKV->inTrans ){
    rc = sqlite3BtreeBeginTrans(pKV->pBt, 0, 0);
    if( rc != SQLITE_OK ){
      KV_LEAVE(pKV);
      return rc;
    }
    autoTrans = 1;
    pKV->inTrans = 1;
  }

  /* Look up CF in metadata table */
  pCur = kvstoreAllocCursor();
  if( !pCur ){
    if( autoTrans ){ kvstoreBtreeRollback(pKV); pKV->inTrans = 0; }
    KV_LEAVE(pKV);
    return SQLITE_NOMEM;
  }
  rc = sqlite3BtreeCursor(pKV->pBt, pKV->iMetaTable, 0, 0, pCur);
  if( rc != SQLITE_OK ){
    kvstoreFreeCursor(pCur);
    if( autoTrans ){ kvstoreBtreeRollback(pKV); pKV->inTrans = 0; }
    KV_LEAVE(pKV);
    return rc;
  }

  int found = 0;
  i64 foundRowid = 0;
  rc = kvstoreMetaSeekKey(pCur, zName, (int)nNameLen, &found, &foundRowid);
  if( rc != SQLITE_OK || !found ){
    kvstoreFreeCursor(pCur);
    if( autoTrans ){ kvstoreBtreeCommit(pKV); pKV->inTrans = 0; }
    KV_LEAVE(pKV);
    return (rc == SQLITE_OK) ? KVSTORE_NOTFOUND : rc;
  }

  /* Re-position cursor on the found rowid and read data */
  {
    int res = 0;
    rc = sqlite3BtreeTableMoveto(pCur, foundRowid, 0, &res);
    if( rc != SQLITE_OK || res != 0 ){
      kvstoreFreeCursor(pCur);
      if( autoTrans ){ kvstoreBtreeCommit(pKV); pKV->inTrans = 0; }
      KV_LEAVE(pKV);
      return KVSTORE_CORRUPT;
    }
  }

  /* Read the payload: [name_len(4) | name | table_root(4)] */
  u32 payloadSz = kvstorePayloadSize(pCur);
  if( (int)payloadSz < 4 + (int)nNameLen + 4 ){
    kvstoreFreeCursor(pCur);
    if( autoTrans ){ kvstoreBtreeCommit(pKV); pKV->inTrans = 0; }
    KV_LEAVE(pKV);
    return KVSTORE_CORRUPT;
  }

  /* Read table root bytes (last 4 bytes of value portion) */
  unsigned char tableRootBytes[4];
  rc = sqlite3BtreePayload(pCur, 4 + (int)nNameLen, 4, tableRootBytes);
  kvstoreFreeCursor(pCur);
  pCur = NULL;

  if( autoTrans ){
    kvstoreBtreeCommit(pKV);
    pKV->inTrans = 0;
  }

  if( rc != SQLITE_OK ){
    KV_LEAVE(pKV);
    return rc;
  }

  iTable = kvstoreGetLen(tableRootBytes);

  /* Create CF structure */
  pCF = (KVColumnFamily*)sqlite3MallocZero(sizeof(KVColumnFamily));
  if( !pCF ){
    KV_LEAVE(pKV);
    return KVSTORE_NOMEM;
  }

  zNameCopy = sqliteStrDup(zName);
  if( !zNameCopy ){
    sqlite3_free(pCF);
    KV_LEAVE(pKV);
    return KVSTORE_NOMEM;
  }

  pCF->pKV = pKV;
  pCF->zName = zNameCopy;
  pCF->iTable = iTable;
  pCF->refCount = 1;


  /* Probe for existing TTL index CFs from a previous session. */
  {
    char zKeyName[SNKV_TTL_NAME_BUFLEN], zExpName[SNKV_TTL_NAME_BUFLEN];
    snprintf(zKeyName, SNKV_TTL_NAME_BUFLEN, "%s%s", SNKV_TTL_KEY_PREFIX, zName);
    snprintf(zExpName, SNKV_TTL_NAME_BUFLEN, "%s%s", SNKV_TTL_EXP_PREFIX, zName);
    KVColumnFamily *pKeyCF2 = NULL, *pExpCF2 = NULL;
    int rcKey = kvstoreCfOpenInternal(pKV, zKeyName, &pKeyCF2);
    int rcExp = kvstoreCfOpenInternal(pKV, zExpName, &pExpCF2);
    if( rcKey == KVSTORE_OK && rcExp == KVSTORE_OK ){
      pCF->pTtlKeyCF    = pKeyCF2;
      pCF->pTtlExpiryCF = pExpCF2;
      pCF->hasTtl       = 1;
      pCF->nTtlActive   = kvstoreCountCFEntries(pKV, pKeyCF2);
    } else {
      /* One TTL index exists without the other: a partial-write orphan. */
      kvstoreClearOrphanTtl(pKV, pKeyCF2, pExpCF2);
    }
  }

  if( kvstoreRegisterCF(pKV, pCF) != KVSTORE_OK ){
    kvstoreFreeCFStruct(pCF);
    kvstoreSetError(pKV, "out of memory registering column family handle");
    KV_LEAVE(pKV);
    return KVSTORE_NOMEM;
  }
  KV_LEAVE(pKV);

  *ppCF = pCF;
  return KVSTORE_OK;
}

/* Add pCF to the list of open handles.  Returns KVSTORE_NOMEM if the list
** cannot grow; the caller must then free the handle and fail, because an
** unregistered handle would miss root-page moves and rollback staleness. */
static int kvstoreRegisterCF(KVStore *pKV, KVColumnFamily *pCF){
  if( pKV->nCF >= pKV->nCFAlloc ){
    int n = pKV->nCFAlloc ? pKV->nCFAlloc*2 : 4;
    KVColumnFamily **a = sqlite3_realloc(pKV->apCF, n*sizeof(*a));
    if( !a ) return KVSTORE_NOMEM;
    pKV->apCF = a; pKV->nCFAlloc = n;
  }
  pKV->apCF[pKV->nCF++] = pCF;
  return KVSTORE_OK;
}

static void kvstoreUnregisterCF(KVStore *pKV, KVColumnFamily *pCF){
  /* The handle is about to be freed: forget its logged root moves (keep
  ** the others in order — undo replays them newest first). */
  {
    int k = 0;
    for( int j = 0; j < pKV->nRootUndo; j++ ){
      KVColumnFamily *p = pKV->aRootUndo[j].pCF;
      if( p != pCF && p != pCF->pTtlKeyCF && p != pCF->pTtlExpiryCF ){
        pKV->aRootUndo[k++] = pKV->aRootUndo[j];
      }
    }
    pKV->nRootUndo = k;
  }
  for( int i = 0; i < pKV->nCF; i++ ){
    if( pKV->apCF[i]==pCF ){ pKV->apCF[i]=pKV->apCF[--pKV->nCF]; return; }
  }
}

/*
** Close column family handle
*/
void kvstore_cf_close(KVColumnFamily *pCF){
  KVStore *pKV;

  if( !pCF ) return;

  pKV = pCF->pKV;

  KV_ENTER(pKV);

  pCF->refCount--;
  if( pCF->refCount <= 0 && pCF != pKV->pDefaultCF ){
    kvstoreUnregisterCF(pKV, pCF);
    /* Free under the lock: this closes the CF's cached read cursor, which
    ** releases pages in the handle's shared page cache. */
    kvstoreFreeCFStruct(pCF);
  }

  KV_LEAVE(pKV);
}

/*
** Internal implementation: Put to column family
*/
static int kvstore_cf_put_internal(
  KVColumnFamily *pCF,
  const void *pKey, int nKey,
  const void *pValue, int nValue
){
  BtCursor *pCur = NULL;
  int rc;
  int autoTrans = 0;
  KVStore *pKV = pCF->pKV;

  KV_ENTER(pKV);

  if( pKV->closing ){
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  if( pKV->isCorrupted ){
    kvstoreSetError(pKV, "cannot put: database is corrupted");
    KV_LEAVE(pKV);
    return KVSTORE_CORRUPT;
  }

  rc = kvstoreValidateKeyValue(pKV, pKey, nKey, pValue, nValue);
  if( rc != KVSTORE_OK ){
    KV_LEAVE(pKV);
    return rc;
  }

  if( pKV->inTrans != 2 ){
    /* Release persistent read (if any) before starting a write — SQLite
    ** forbids upgrading when readLock==0 (WAL checkpoint slot). */
    if( pKV->inTrans == 1 ){
      kvstoreInvalidateReadCursors(pKV);
      kvstoreBtreeCommit(pKV);
      pKV->inTrans = 0;
    }
    rc = sqlite3BtreeBeginTrans(pKV->pBt, 1, 0);
    if( rc != SQLITE_OK ){
      kvstoreRestorePersistentRead(pKV);
      KV_LEAVE(pKV);
      return rc;
    }
    autoTrans = 1;
    pKV->inTrans = 2;
  }

  pCur = kvstoreAllocCursor();
  if( !pCur ){
    if( autoTrans ){ kvstoreBtreeRollback(pKV); pKV->inTrans = 0; }
    KV_LEAVE(pKV);
    return SQLITE_NOMEM;
  }
  rc = sqlite3BtreeCursor(pKV->pBt, pCF->iTable, 1, pKV->pKeyInfo, pCur);
  if( rc != SQLITE_OK ){
    kvstoreCheckCorruption(pKV, rc);
    kvstoreFreeCursor(pCur);
    if( autoTrans ){ kvstoreBtreeRollback(pKV); pKV->inTrans = 0; }
    KV_LEAVE(pKV);
    return rc;
  }

  /* Encode [key_len | key | value] as a single BLOBKEY entry; for an
  ** encrypted store the value is encrypted straight into it (one copy of
  ** the value, not two).  Small payloads use a stack buffer. */
  {
    unsigned char stackBuf[512];
    unsigned char *pEncoded;
    int nEncoded = kvstoreEncodeBlobEnc(pKey, nKey, pValue, nValue,
                                        pKV->bEncrypted ? pKV->aEncKey : NULL,
                                        stackBuf, (int)sizeof(stackBuf),
                                        &pEncoded);
    if( nEncoded < 0 ){
      kvstoreFreeCursor(pCur);
      if( autoTrans ){ kvstoreBtreeRollback(pKV); pKV->inTrans = 0; }
      KV_LEAVE(pKV);
      return nEncoded == -1 ? SQLITE_NOMEM : KVSTORE_ERROR;
    }

    BtreePayload payload;
    memset(&payload, 0, sizeof(payload));
    payload.pKey  = pEncoded;
    payload.nKey  = nEncoded;
    /* pData and nData are 0 for index/BLOBKEY tables */

    rc = sqlite3BtreeInsert(pCur, &payload, 0, 0);
    if( pEncoded != stackBuf ) sqlite3_free(pEncoded);
  }
  kvstoreFreeCursor(pCur);

  /* TTL cleanup: if this CF has TTL index CFs and the write succeeded,
  ** remove any existing TTL entries for this key so that a previous
  ** put_ttl on the same key cannot cause a future expiry on the new value.
  */
  if( rc == SQLITE_OK && kvstoreTtlActive(pCF) ){
    void *pOldTtl = NULL; int nOldTtl = 0;
    int rck = kvstoreRawBtreeGetPlain(pKV, pCF->pTtlKeyCF->iTable,
                                  pKey, nKey, &pOldTtl, &nOldTtl);
    if( rck == SQLITE_OK && nOldTtl == 8 ){
      unsigned char *pExpKey = (unsigned char*)sqlite3Malloc(8 + nKey);
      if( pExpKey ){
        memcpy(pExpKey, pOldTtl, 8);
        memcpy(pExpKey + 8, pKey, nKey);
        kvstoreRawBtreeDelete(pKV, pCF->pTtlExpiryCF->iTable, pExpKey, 8 + nKey);
        sqlite3_free(pExpKey);
      }
      kvstoreRawBtreeDelete(pKV, pCF->pTtlKeyCF->iTable, pKey, nKey);
      if( pCF->nTtlActive > 0 ) pCF->nTtlActive--;
    }
    if( pOldTtl ) sqlite3_free(pOldTtl);
  }

  if( rc == SQLITE_OK ){
    pKV->stats.nPuts++;
    pKV->stats.nBytesWritten += (u64)nKey + (u64)nValue;
    if( autoTrans ){
      rc = kvstoreBtreeCommit(pKV);
      pKV->inTrans = 0;
      /* Restore persistent read transaction */
      if( rc == SQLITE_OK ){
        kvstoreAutoCheckpoint(pKV);
        if( sqlite3BtreeBeginTrans(pKV->pBt, 0, 0) == SQLITE_OK ){
          pKV->inTrans = 1;
        }
      }
    }
  }else{
    kvstoreCheckCorruption(pKV, rc);
    if( autoTrans ){
      kvstoreBtreeRollback(pKV);
      pKV->inTrans = 0;
      /* Restore persistent read transaction */
      if( sqlite3BtreeBeginTrans(pKV->pBt, 0, 0) == SQLITE_OK ){
        pKV->inTrans = 1;
      }
    }
  }

  KV_LEAVE(pKV);

  return rc;
}

/*
** Internal implementation: Get from column family
*/
static int kvstore_cf_get_internal(
  KVColumnFamily *pCF,
  const void *pKey, int nKey,
  void **ppValue, int *pnValue
){
  BtCursor *pCur = NULL;
  int rc;
  KVStore *pKV = pCF->pKV;

  if( !ppValue || !pnValue ){
    KV_ENTER(pKV);
    kvstoreSetError(pKV, "invalid parameters to get");
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  *ppValue = NULL;
  *pnValue = 0;

  KV_ENTER(pKV);

  if( pKV->closing ){
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  if( pKV->isCorrupted ){
    kvstoreSetError(pKV, "cannot get: database is corrupted");
    KV_LEAVE(pKV);
    return KVSTORE_CORRUPT;
  }

  if( !pKey || nKey <= 0 ){
    kvstoreSetError(pKV, "invalid key");
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  if( !pKV->inTrans ){
    /* Persistent read transaction normally keeps inTrans>=1; fall back if not. */
    rc = sqlite3BtreeBeginTrans(pKV->pBt, 0, 0);
    if( rc != SQLITE_OK ){
      KV_LEAVE(pKV);
      return rc;
    }
    pKV->inTrans = 1;
  }

  /* Use the cached read cursor — no malloc/free per call. */
  pCur = kvstoreGetReadCursor(pCF);
  if( !pCur ){
    KV_LEAVE(pKV);
    return SQLITE_NOMEM;
  }

  int found = 0;
  rc = kvstoreSeekKey(pCur, pKV->pKeyInfo, pKey, nKey, &found);
  if( rc != SQLITE_OK || !found ){
    KV_LEAVE(pKV);
    return (rc == SQLITE_OK) ? KVSTORE_NOTFOUND : rc;
  }

  /* TTL lazy-expiry check.  kvstoreRawBtreeGet on the key CF (a different
  ** table) does not disturb pCur which is positioned on the data CF. */
  if( kvstoreTtlActive(pCF) ){
    void *pTtlVal = NULL; int nTtlVal = 0;
    int rck = kvstoreRawBtreeGetPlain(pKV, pCF->pTtlKeyCF->iTable,
                                  pKey, nKey, &pTtlVal, &nTtlVal);
    if( rck == SQLITE_OK && nTtlVal == 8 ){
      int64_t expireMs = kvstoreDecodeBE64((const unsigned char*)pTtlVal);
      sqlite3_free(pTtlVal);
      if( kvstore_now_ms() >= expireMs ){
        /* Expired — invalidate cached cursor, upgrade tx, lazy-delete. */
        kvstoreFreeCursor(pCF->pReadCur);
        pCF->pReadCur = NULL;
        if( pKV->inTrans == 2 ){
          /* Caller owns this write transaction (via kvstore_begin) — do not
          ** commit or mutate it here. Defer reclamation to a later get or
          ** an explicit purge once the caller's transaction has ended. */
        }else{
          if( pKV->inTrans == 1 ){
            kvstoreInvalidateReadCursors(pKV);
            kvstoreBtreeCommit(pKV); pKV->inTrans = 0;
          }
          if( sqlite3BtreeBeginTrans(pKV->pBt, 1, 0) == SQLITE_OK ){
            pKV->inTrans = 2;
            kvstoreRawBtreeDelete(pKV, pCF->iTable, pKey, nKey);
            kvstoreRawBtreeDelete(pKV, pCF->pTtlKeyCF->iTable, pKey, nKey);
            unsigned char expBuf[8]; kvstoreEncodeBE64(expBuf, expireMs);
            unsigned char *pExpKey = (unsigned char*)sqlite3Malloc(8 + nKey);
            if( pExpKey ){
              memcpy(pExpKey, expBuf, 8);
              memcpy(pExpKey + 8, pKey, nKey);
              kvstoreRawBtreeDelete(pKV, pCF->pTtlExpiryCF->iTable, pExpKey, 8 + nKey);
              sqlite3_free(pExpKey);
            }
            if( pCF->nTtlActive > 0 ) pCF->nTtlActive--;
            pKV->stats.nTtlExpired++;
            kvstoreBtreeCommit(pKV); pKV->inTrans = 0;
            kvstoreAutoCheckpoint(pKV);
            if( sqlite3BtreeBeginTrans(pKV->pBt, 0, 0) == SQLITE_OK ) pKV->inTrans = 1;
          }
        }
        KV_LEAVE(pKV);
        return KVSTORE_NOTFOUND;
      }
    } else {
      if( pTtlVal ) sqlite3_free(pTtlVal);
    }
  }

  /* Cursor is positioned on the matching entry — read the value portion. */
  u32 payloadSz = kvstorePayloadSize(pCur);
  int storedKeyLen = 0;
  {
    unsigned char hdr[4];
    rc = sqlite3BtreePayload(pCur, 0, 4, hdr);
    if( rc == SQLITE_OK ){
      storedKeyLen = kvstoreGetLen(hdr);
      /* A damaged length would make valueLen larger than the record. */
      if( storedKeyLen < 0 || 4 + (i64)storedKeyLen > (i64)payloadSz ) rc = KVSTORE_CORRUPT;
    }
  }

  int valueLen = (int)payloadSz - 4 - storedKeyLen;
  void *pValue = NULL;
  if( rc == SQLITE_OK && valueLen > 0 ){
    pValue = sqlite3Malloc(valueLen);
    if( !pValue ){
      rc = SQLITE_NOMEM;
    }else{
      rc = sqlite3BtreePayload(pCur, 4 + storedKeyLen, valueLen, pValue);
      if( rc != SQLITE_OK ){
        sqlite3_free(pValue);
        pValue = NULL;
      }
    }
  }

  /* Decrypt value if the store is encrypted */
  if( rc == SQLITE_OK && pKV->bEncrypted && pValue && valueLen > 0 ){
    if( valueLen < SNKV_ENC_OVERHEAD ){
      sqlite3_free(pValue);
      KV_LEAVE(pKV);
      return KVSTORE_CORRUPT;
    }
    /* In place: the caller gets the same buffer, so a read holds one copy
    ** of the value, not ciphertext + plaintext. */
    int nPlain = kvstoreEncDecryptInPlace((uint8_t *)pValue, pKV->aEncKey, valueLen);
    if( nPlain < 0 ){
      sqlite3_free(pValue);
      KV_LEAVE(pKV);
      return KVSTORE_AUTH_FAILED;
    }
    valueLen  = nPlain;
  }

  if( rc == SQLITE_OK ){
    pKV->stats.nGets++;
    *ppValue = pValue;
    *pnValue = (valueLen > 0) ? valueLen : 0;
    pKV->stats.nBytesRead += (u64)*pnValue;
  }

  KV_LEAVE(pKV);

  return rc;
}

/*
** Internal implementation: Delete from column family
*/
static int kvstore_cf_delete_internal(
  KVColumnFamily *pCF,
  const void *pKey, int nKey
){
  BtCursor *pCur = NULL;
  int rc;
  int autoTrans = 0;
  KVStore *pKV = pCF->pKV;

  KV_ENTER(pKV);

  if( pKV->closing ){
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  if( pKV->isCorrupted ){
    kvstoreSetError(pKV, "cannot delete: database is corrupted");
    KV_LEAVE(pKV);
    return KVSTORE_CORRUPT;
  }

  if( !pKey || nKey <= 0 ){
    kvstoreSetError(pKV, "invalid key");
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  if( pKV->inTrans != 2 ){
    /* Release persistent read (if any) before starting a write. */
    if( pKV->inTrans == 1 ){
      kvstoreInvalidateReadCursors(pKV);
      kvstoreBtreeCommit(pKV);
      pKV->inTrans = 0;
    }
    rc = sqlite3BtreeBeginTrans(pKV->pBt, 1, 0);
    if( rc != SQLITE_OK ){
      kvstoreRestorePersistentRead(pKV);
      KV_LEAVE(pKV);
      return rc;
    }
    autoTrans = 1;
    pKV->inTrans = 2;
  }

  pCur = kvstoreAllocCursor();
  if( !pCur ){
    if( autoTrans ){ kvstoreBtreeRollback(pKV); pKV->inTrans = 0; }
    KV_LEAVE(pKV);
    return SQLITE_NOMEM;
  }
  rc = sqlite3BtreeCursor(pKV->pBt, pCF->iTable, 1, pKV->pKeyInfo, pCur);
  if( rc != SQLITE_OK ){
    kvstoreFreeCursor(pCur);
    if( autoTrans ){ kvstoreBtreeRollback(pKV); pKV->inTrans = 0; }
    KV_LEAVE(pKV);
    return rc;
  }

  int found = 0;
  rc = kvstoreSeekKey(pCur, pKV->pKeyInfo, pKey, nKey, &found);
  if( rc != SQLITE_OK || !found ){
    kvstoreFreeCursor(pCur);
    if( autoTrans ){ kvstoreBtreeCommit(pKV); pKV->inTrans = 0; }
    KV_LEAVE(pKV);
    return (rc == SQLITE_OK) ? KVSTORE_NOTFOUND : rc;
  }

  /* Pre-read TTL for cleanup (need expireMs to delete from expiry CF). */
  void *pOldTtl = NULL; int nOldTtl = 0;
  if( pCF->hasTtl && pCF->pTtlKeyCF ){
    kvstoreRawBtreeGetPlain(pKV, pCF->pTtlKeyCF->iTable, pKey, nKey,
                       &pOldTtl, &nOldTtl);
  }

  /* Cursor is already positioned — delete the entry */
  rc = sqlite3BtreeDelete(pCur, 0);
  kvstoreFreeCursor(pCur);

  /* TTL cleanup — runs only when the data delete succeeded. */
  if( rc == SQLITE_OK && pOldTtl && nOldTtl == 8 ){
    unsigned char *pExpKey = (unsigned char*)sqlite3Malloc(8 + nKey);
    if( pExpKey ){
      memcpy(pExpKey, pOldTtl, 8);
      memcpy(pExpKey + 8, pKey, nKey);
      kvstoreRawBtreeDelete(pKV, pCF->pTtlExpiryCF->iTable, pExpKey, 8 + nKey);
      sqlite3_free(pExpKey);
    }
    kvstoreRawBtreeDelete(pKV, pCF->pTtlKeyCF->iTable, pKey, nKey);
    if( pCF->nTtlActive > 0 ) pCF->nTtlActive--;
  }
  if( pOldTtl ) sqlite3_free(pOldTtl);

  if( rc == SQLITE_OK ){
    pKV->stats.nDeletes++;
    if( autoTrans ){
      rc = kvstoreBtreeCommit(pKV);
      pKV->inTrans = 0;
      /* Restore persistent read transaction */
      if( rc == SQLITE_OK ){
        kvstoreAutoCheckpoint(pKV);
        if( sqlite3BtreeBeginTrans(pKV->pBt, 0, 0) == SQLITE_OK ){
          pKV->inTrans = 1;
        }
      }
    }
  }else{
    if( autoTrans ){
      kvstoreBtreeRollback(pKV);
      pKV->inTrans = 0;
      /* Restore persistent read transaction */
      if( sqlite3BtreeBeginTrans(pKV->pBt, 0, 0) == SQLITE_OK ){
        pKV->inTrans = 1;
      }
    }
  }

  KV_LEAVE(pKV);

  return rc;
}

/*
** Internal implementation: Check existence in column family
*/
static int kvstore_cf_exists_internal(
  KVColumnFamily *pCF,
  const void *pKey, int nKey,
  int *pExists
){
  BtCursor *pCur = NULL;
  int rc;
  KVStore *pKV = pCF->pKV;

  if( !pExists ){
    KV_ENTER(pKV);
    kvstoreSetError(pKV, "invalid parameters to exists");
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  *pExists = 0;

  KV_ENTER(pKV);

  if( pKV->closing ){
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  if( pKV->isCorrupted ){
    kvstoreSetError(pKV, "cannot check existence: database is corrupted");
    KV_LEAVE(pKV);
    return KVSTORE_CORRUPT;
  }

  if( !pKey || nKey <= 0 ){
    kvstoreSetError(pKV, "invalid key");
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  if( !pKV->inTrans ){
    /* Persistent read transaction normally keeps inTrans>=1; fall back if not. */
    rc = sqlite3BtreeBeginTrans(pKV->pBt, 0, 0);
    if( rc != SQLITE_OK ){
      KV_LEAVE(pKV);
      return rc;
    }
    pKV->inTrans = 1;
  }

  /* Use the cached read cursor — no malloc/free per call. */
  pCur = kvstoreGetReadCursor(pCF);
  if( !pCur ){
    KV_LEAVE(pKV);
    return SQLITE_NOMEM;
  }

  int found = 0;
  rc = kvstoreSeekKey(pCur, pKV->pKeyInfo, pKey, nKey, &found);

  if( rc == SQLITE_OK ){
    *pExists = found;
  }

  /* TTL lazy-expiry check — same logic as kvstore_cf_get_internal. */
  if( rc == SQLITE_OK && found &&
      kvstoreTtlActive(pCF) ){
    void *pTtlVal = NULL; int nTtlVal = 0;
    int rck = kvstoreRawBtreeGetPlain(pKV, pCF->pTtlKeyCF->iTable,
                                  pKey, nKey, &pTtlVal, &nTtlVal);
    if( rck == SQLITE_OK && nTtlVal == 8 ){
      int64_t expireMs = kvstoreDecodeBE64((const unsigned char*)pTtlVal);
      sqlite3_free(pTtlVal);
      if( kvstore_now_ms() >= expireMs ){
        kvstoreFreeCursor(pCF->pReadCur);
        pCF->pReadCur = NULL;
        if( pKV->inTrans == 2 ){
          /* Caller owns this write transaction — defer reclamation, see
          ** kvstore_cf_get_internal for the same guard and rationale. */
        }else{
          if( pKV->inTrans == 1 ){
            kvstoreInvalidateReadCursors(pKV);
            kvstoreBtreeCommit(pKV); pKV->inTrans = 0;
          }
          if( sqlite3BtreeBeginTrans(pKV->pBt, 1, 0) == SQLITE_OK ){
            pKV->inTrans = 2;
            kvstoreRawBtreeDelete(pKV, pCF->iTable, pKey, nKey);
            kvstoreRawBtreeDelete(pKV, pCF->pTtlKeyCF->iTable, pKey, nKey);
            unsigned char expBuf[8]; kvstoreEncodeBE64(expBuf, expireMs);
            unsigned char *pExpKey = (unsigned char*)sqlite3Malloc(8 + nKey);
            if( pExpKey ){
              memcpy(pExpKey, expBuf, 8);
              memcpy(pExpKey + 8, pKey, nKey);
              kvstoreRawBtreeDelete(pKV, pCF->pTtlExpiryCF->iTable, pExpKey, 8 + nKey);
              sqlite3_free(pExpKey);
            }
            if( pCF->nTtlActive > 0 ) pCF->nTtlActive--;
            pKV->stats.nTtlExpired++;
            kvstoreBtreeCommit(pKV); pKV->inTrans = 0;
            kvstoreAutoCheckpoint(pKV);
            if( sqlite3BtreeBeginTrans(pKV->pBt, 0, 0) == SQLITE_OK ) pKV->inTrans = 1;
          }
        }
        *pExists = 0;
        KV_LEAVE(pKV);
        return KVSTORE_OK;
      }
    } else {
      if( pTtlVal ) sqlite3_free(pTtlVal);
    }
  }

  KV_LEAVE(pKV);

  return rc;
}

/*
** Public CF operations - just call internal versions
*/
int kvstore_cf_put(KVColumnFamily *pCF, const void *pKey, int nKey,
                   const void *pValue, int nValue){
  if( !pCF ) return KVSTORE_ERROR;
  return kvstore_cf_put_internal(pCF, pKey, nKey, pValue, nValue);
}

int kvstore_cf_get(KVColumnFamily *pCF, const void *pKey, int nKey,
                   void **ppValue, int *pnValue){
  if( !pCF ) return KVSTORE_ERROR;
  return kvstore_cf_get_internal(pCF, pKey, nKey, ppValue, pnValue);
}

int kvstore_cf_delete(KVColumnFamily *pCF, const void *pKey, int nKey){
  if( !pCF ) return KVSTORE_ERROR;
  return kvstore_cf_delete_internal(pCF, pKey, nKey);
}

int kvstore_cf_exists(KVColumnFamily *pCF, const void *pKey, int nKey, int *pExists){
  if( !pCF ) return KVSTORE_ERROR;
  return kvstore_cf_exists_internal(pCF, pKey, nKey, pExists);
}

/*
** Create an iterator for default CF
*/
int kvstore_iterator_create(KVStore *pKV, KVIterator **ppIter){
  if( !pKV || !pKV->pDefaultCF ){
    return KVSTORE_ERROR;
  }
  return kvstore_cf_iterator_create(pKV->pDefaultCF, ppIter);
}

/*
** Create an iterator for specific CF
*/
int kvstore_cf_iterator_create(KVColumnFamily *pCF, KVIterator **ppIter){
  KVIterator *pIter;
  int rc;
  KVStore *pKV;

  if( !pCF || !ppIter ){
    return KVSTORE_ERROR;
  }

  pKV = pCF->pKV;
  *ppIter = NULL;

  KV_ENTER(pKV);

  if( pKV->closing ){
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  if( pKV->isCorrupted ){
    kvstoreSetError(pKV, "cannot create iterator: database is corrupted");
    KV_LEAVE(pKV);
    return KVSTORE_CORRUPT;
  }

  pIter = (KVIterator*)sqlite3MallocZero(sizeof(KVIterator));
  if( !pIter ){
    kvstoreSetError(pKV, "out of memory allocating iterator");
    KV_LEAVE(pKV);
    return KVSTORE_NOMEM;
  }

  pIter->pCF = pCF;
  pCF->refCount++;  /* Hold reference to CF */
  pIter->eof = 1;
  pIter->ownsTrans = 0;
  pIter->isValid = 1;

  if( !pKV->inTrans ){
    rc = sqlite3BtreeBeginTrans(pKV->pBt, 0, 0);
    if( rc != SQLITE_OK ){
      sqlite3_free(pIter);
      pCF->refCount--;
      KV_LEAVE(pKV);
      return rc;
    }
    pIter->ownsTrans = 1;
    pKV->inTrans = 1;
  }

  pIter->pCur = kvstoreAllocCursor();
  if( !pIter->pCur ){
    if( pIter->ownsTrans ){
      kvstoreBtreeRollback(pKV);
      pKV->inTrans = 0;
    }
    pCF->refCount--;
    sqlite3_free(pIter);
    KV_LEAVE(pKV);
    return SQLITE_NOMEM;
  }
  rc = sqlite3BtreeCursor(pKV->pBt, pCF->iTable, 0, pKV->pKeyInfo, pIter->pCur);
  if( rc != SQLITE_OK ){
    kvstoreCheckCorruption(pKV, rc);
    if( pIter->ownsTrans ){
      kvstoreBtreeRollback(pKV);
      pKV->inTrans = 0;
    }
    pCF->refCount--;
    sqlite3_free(pIter->pCur);
    sqlite3_free(pIter);
    KV_LEAVE(pKV);
    return rc;
  }

  pKV->stats.nIterations++;

  /* Register in the store's open-iterator list.  kvstore_close() walks
  ** this list to force-close cursors before tearing down the B-tree. */
  pIter->pNext = pKV->pIterList;
  pKV->pIterList = pIter;

  KV_LEAVE(pKV);

  *ppIter = pIter;
  return KVSTORE_OK;
}

/*
** Create a prefix iterator for a specific column family.
** The iterator is positioned at the first key >= prefix.
** Subsequent calls to kvstore_iterator_next will stop when keys
** no longer start with the prefix.
*/
int kvstore_cf_prefix_iterator_create(
  KVColumnFamily *pCF,
  const void *pPrefix, int nPrefix,
  KVIterator **ppIter
){
  int rc;
  KVIterator *pIter;

  if( !pCF || !ppIter || !pPrefix || nPrefix <= 0 ){
    return KVSTORE_ERROR;
  }

  /* Create a normal iterator first */
  rc = kvstore_cf_iterator_create(pCF, ppIter);
  if( rc != KVSTORE_OK ) return rc;

  pIter = *ppIter;

  /* Store a copy of the prefix */
  pIter->pPrefix = sqlite3Malloc(nPrefix);
  if( !pIter->pPrefix ){
    kvstore_iterator_close(pIter);
    *ppIter = NULL;
    return KVSTORE_NOMEM;
  }
  memcpy(pIter->pPrefix, pPrefix, nPrefix);
  pIter->nPrefix = nPrefix;

  /* Position iterator at the first matching key */
  rc = kvstore_iterator_first(pIter);
  if( rc != KVSTORE_OK ){
    kvstore_iterator_close(pIter);
    *ppIter = NULL;
    return rc;
  }

  return KVSTORE_OK;
}

/*
** Create a prefix iterator for the default column family.
*/
int kvstore_prefix_iterator_create(
  KVStore *pKV,
  const void *pPrefix, int nPrefix,
  KVIterator **ppIter
){
  if( !pKV || !pKV->pDefaultCF ){
    return KVSTORE_ERROR;
  }
  return kvstore_cf_prefix_iterator_create(pKV->pDefaultCF, pPrefix, nPrefix, ppIter);
}

/*
** Create a reverse iterator for a specific column family.
** The iterator starts before the last entry; call kvstore_iterator_last()
** to position at the largest key, then kvstore_iterator_prev() to advance.
*/
int kvstore_cf_reverse_iterator_create(KVColumnFamily *pCF, KVIterator **ppIter){
  int rc = kvstore_cf_iterator_create(pCF, ppIter);
  if( rc != KVSTORE_OK ) return rc;
  (*ppIter)->reverse = 1;
  return KVSTORE_OK;
}

/*
** Create a reverse iterator for the default column family.
*/
int kvstore_reverse_iterator_create(KVStore *pKV, KVIterator **ppIter){
  if( !pKV || !pKV->pDefaultCF ) return KVSTORE_ERROR;
  return kvstore_cf_reverse_iterator_create(pKV->pDefaultCF, ppIter);
}

/*
** Create a reverse prefix iterator for a specific column family.
** Scoped to keys starting with (pPrefix, nPrefix).  kvstore_iterator_last()
** positions at the last matching key; kvstore_iterator_prev() walks backward
** and sets eof=1 when keys no longer match the prefix.
** pPrefix bytes are copied; caller may free immediately after return.
*/
int kvstore_cf_reverse_prefix_iterator_create(
  KVColumnFamily *pCF,
  const void *pPrefix, int nPrefix,
  KVIterator **ppIter
){
  int rc;
  KVIterator *pIter;

  if( !pCF || !ppIter || !pPrefix || nPrefix <= 0 ){
    return KVSTORE_ERROR;
  }

  rc = kvstore_cf_iterator_create(pCF, ppIter);
  if( rc != KVSTORE_OK ) return rc;

  pIter = *ppIter;
  pIter->reverse = 1;

  pIter->pPrefix = sqlite3Malloc(nPrefix);
  if( !pIter->pPrefix ){
    kvstore_iterator_close(pIter);
    *ppIter = NULL;
    return KVSTORE_NOMEM;
  }
  memcpy(pIter->pPrefix, pPrefix, nPrefix);
  pIter->nPrefix = nPrefix;

  /* Position at the last matching key. */
  rc = kvstore_iterator_last(pIter);
  if( rc != KVSTORE_OK ){
    kvstore_iterator_close(pIter);
    *ppIter = NULL;
    return rc;
  }

  return KVSTORE_OK;
}

/*
** Create a reverse prefix iterator for the default column family.
*/
int kvstore_reverse_prefix_iterator_create(
  KVStore *pKV,
  const void *pPrefix, int nPrefix,
  KVIterator **ppIter
){
  if( !pKV || !pKV->pDefaultCF ) return KVSTORE_ERROR;
  return kvstore_cf_reverse_prefix_iterator_create(
           pKV->pDefaultCF, pPrefix, nPrefix, ppIter);
}

/*
** Check if the current cursor entry's key starts with the iterator's prefix.
** Returns 1 if match (or no prefix filter), 0 otherwise.
*/
static int kvstoreIterCheckPrefix(KVIterator *pIter){
  unsigned char hdr[4];
  int rc, keyLen;

  if( !pIter->pPrefix ) return 1;
  if( pIter->eof ) return 0;

  u32 payloadSz = kvstorePayloadSize(pIter->pCur);
  if( payloadSz < (u32)(4 + pIter->nPrefix) ) return 0;

  rc = sqlite3BtreePayload(pIter->pCur, 0, 4, hdr);
  if( rc != SQLITE_OK ) return 0;
  keyLen = kvstoreGetLen(hdr);
  if( keyLen < pIter->nPrefix ) return 0;

  /* Read just the prefix-length portion of the stored key and compare */
  {
    unsigned char stackBuf[256];
    void *pBuf = (pIter->nPrefix <= (int)sizeof(stackBuf))
                   ? stackBuf
                   : sqlite3Malloc(pIter->nPrefix);
    int match;
    if( !pBuf ) return 0;
    rc = sqlite3BtreePayload(pIter->pCur, 4, pIter->nPrefix, pBuf);
    match = (rc == SQLITE_OK && memcmp(pBuf, pIter->pPrefix, pIter->nPrefix) == 0);
    if( pBuf != stackBuf ) sqlite3_free(pBuf);
    return match;
  }
}

/*
** While the iterator is positioned on an expired key, skip past it WITHOUT
** deleting.  Deleting from inside an iterator requires committing the
** store's transaction mid-iteration, which invalidates every other open
** iterator and cached cursor on the same store and breaks ownsTrans
** accounting.  Reclamation of expired entries is the job of
** kvstore_cf_purge_expired() and the point-lookup paths (get/exists).
** No locks are held on entry; acquires pKV->pMutex internally
** for each TTL lookup.
*/
/* Caller holds pKV->pMutex (called only from the iterator ...Impl functions). */
static int kvstoreIterSkipExpired(KVIterator *pIter){
  KVColumnFamily *pCF = pIter->pCF;
  KVStore *pKV = pCF->pKV;

  int ttlActive = kvstoreTtlActive(pCF);
  if( !ttlActive ) return SQLITE_OK;

  for(;;){
    if( pIter->eof ) return SQLITE_OK;

    /* Read the current key from the iterator cursor. */
    u32 payloadSz = kvstorePayloadSize(pIter->pCur);
    if( payloadSz < 4 ) return SQLITE_OK;
    unsigned char hdr[4];
    int rc = sqlite3BtreePayload(pIter->pCur, 0, 4, hdr);
    if( rc != SQLITE_OK ) return rc;
    int keyLen = kvstoreGetLen(hdr);
    if( keyLen <= 0 || 4 + keyLen > (int)payloadSz ) return SQLITE_OK;

    if( pIter->nKeyBuf < keyLen ){
      void *pNew = sqlite3Realloc(pIter->pKeyBuf, keyLen);
      if( !pNew ) return SQLITE_NOMEM;
      pIter->pKeyBuf = pNew;
      pIter->nKeyBuf = keyLen;
    }
    rc = sqlite3BtreePayload(pIter->pCur, 4, keyLen, pIter->pKeyBuf);
    if( rc != SQLITE_OK ) return rc;

    /* Look up the TTL entry for this key (plain — TTL CFs are unencrypted). */
    void *pTtlVal = NULL; int nTtlVal = 0;
    kvstoreRawBtreeGetPlain(pKV, pCF->pTtlKeyCF->iTable,
                            pIter->pKeyBuf, keyLen, &pTtlVal, &nTtlVal);

    if( !pTtlVal || nTtlVal != 8 ){
      if( pTtlVal ) sqlite3_free(pTtlVal);
      return SQLITE_OK;  /* no TTL on this key — yield it */
    }
    int64_t expireMs = kvstoreDecodeBE64((const unsigned char*)pTtlVal);
    sqlite3_free(pTtlVal);

    if( kvstore_now_ms() < expireMs ) return SQLITE_OK;  /* live — yield it */

    /* Expired — step past it without touching the B-tree contents. */
    rc = sqlite3BtreeNext(pIter->pCur, 0);
    if( rc == SQLITE_DONE ){ pIter->eof = 1; return SQLITE_OK; }
    if( rc != SQLITE_OK ){ pIter->eof = 1; return rc; }

    /* Check prefix bound after advancing. */
    if( pIter->pPrefix && !kvstoreIterCheckPrefix(pIter) ){
      pIter->eof = 1;
      return SQLITE_OK;
    }
    /* Loop to check the next entry's TTL. */
  }
}

/*
** Reverse-direction twin of kvstoreIterSkipExpired: skip past expired
** entries WITHOUT deleting, stepping backwards.
** No locks are held on entry; acquires pKV->pMutex internally.
*/
/* Caller holds pKV->pMutex (called only from the iterator ...Impl functions). */
static int kvstoreIterSkipExpiredReverse(KVIterator *pIter){
  KVColumnFamily *pCF = pIter->pCF;
  KVStore *pKV = pCF->pKV;

  int ttlActive = kvstoreTtlActive(pCF);
  if( !ttlActive ) return SQLITE_OK;

  for(;;){
    if( pIter->eof ) return SQLITE_OK;

    u32 payloadSz = kvstorePayloadSize(pIter->pCur);
    if( payloadSz < 4 ) return SQLITE_OK;
    unsigned char hdr[4];
    int rc = sqlite3BtreePayload(pIter->pCur, 0, 4, hdr);
    if( rc != SQLITE_OK ) return rc;
    int keyLen = kvstoreGetLen(hdr);
    if( keyLen <= 0 || 4 + keyLen > (int)payloadSz ) return SQLITE_OK;

    if( pIter->nKeyBuf < keyLen ){
      void *pNew = sqlite3Realloc(pIter->pKeyBuf, keyLen);
      if( !pNew ) return SQLITE_NOMEM;
      pIter->pKeyBuf = pNew;
      pIter->nKeyBuf = keyLen;
    }
    rc = sqlite3BtreePayload(pIter->pCur, 4, keyLen, pIter->pKeyBuf);
    if( rc != SQLITE_OK ) return rc;

    void *pTtlVal = NULL; int nTtlVal = 0;
    kvstoreRawBtreeGetPlain(pKV, pCF->pTtlKeyCF->iTable,
                            pIter->pKeyBuf, keyLen, &pTtlVal, &nTtlVal);

    if( !pTtlVal || nTtlVal != 8 ){
      if( pTtlVal ) sqlite3_free(pTtlVal);
      return SQLITE_OK;
    }
    int64_t expireMs = kvstoreDecodeBE64((const unsigned char*)pTtlVal);
    sqlite3_free(pTtlVal);

    if( kvstore_now_ms() < expireMs ) return SQLITE_OK;

    /* Expired — step past it without touching the B-tree contents. */
    rc = sqlite3BtreePrevious(pIter->pCur, 0);
    if( rc == SQLITE_DONE ){ pIter->eof = 1; return SQLITE_OK; }
    if( rc != SQLITE_OK ){ pIter->eof = 1; return rc; }

    /* Check prefix bound after retreating. */
    if( pIter->pPrefix && !kvstoreIterCheckPrefix(pIter) ){
      pIter->eof = 1;
      return SQLITE_OK;
    }
    /* Loop to check the previous entry's TTL. */
  }
}

/*
** Move iterator to first entry
*/
static int kvstoreIterFirstImpl(KVIterator *pIter){
  int rc, res;

  if( !pIter || !pIter->isValid ){
    return KVSTORE_ERROR;
  }

  if( pIter->pPrefix ){
    /* Prefix iterator: seek to the first key >= prefix */
    KVStore *pKV = pIter->pCF->pKV;
    UnpackedRecord *pIdxKey = sqlite3VdbeAllocUnpackedRecord(pKV->pKeyInfo);
    if( !pIdxKey ) return SQLITE_NOMEM;

    pIdxKey->u.z       = (char *)pIter->pPrefix;
    pIdxKey->n         = pIter->nPrefix;
    pIdxKey->nField    = 1;
    pIdxKey->default_rc = 0;

    rc = sqlite3BtreeIndexMoveto(pIter->pCur, pIdxKey, &res);
    sqlite3DbFree(pKV->pKeyInfo->db, pIdxKey);
    if( rc != SQLITE_OK ) return rc;

    if( res < 0 ){
      /* Cursor is before the first matching key — advance */
      rc = sqlite3BtreeNext(pIter->pCur, 0);
      if( rc == SQLITE_DONE ){
        pIter->eof = 1;
        return SQLITE_OK;
      }
      if( rc != SQLITE_OK ) return rc;
    }
    pIter->eof = 0;
    if( !kvstoreIterCheckPrefix(pIter) ){
      pIter->eof = 1;
    }
  }else{
    rc = sqlite3BtreeFirst(pIter->pCur, &res);
    if( rc == SQLITE_OK ){
      pIter->eof = res;
    }
  }

  if( rc == SQLITE_OK && !pIter->eof ){
    rc = kvstoreIterSkipExpired(pIter);
  }
  return rc;
}

/*
** Move iterator to next entry
*/
static int kvstoreIterNextImpl(KVIterator *pIter){
  int rc;

  if( !pIter || !pIter->isValid ){
    return KVSTORE_ERROR;
  }

  if( pIter->eof ){
    return KVSTORE_OK;
  }

  rc = sqlite3BtreeNext(pIter->pCur, 0);
  if( rc == SQLITE_DONE ){
    pIter->eof = 1;
    rc = SQLITE_OK;
  }else if( rc == SQLITE_OK && pIter->pPrefix ){
    /* Check prefix bound — keys are sorted, so first mismatch means done */
    if( !kvstoreIterCheckPrefix(pIter) ){
      pIter->eof = 1;
    }
  }

  if( rc == SQLITE_OK && !pIter->eof ){
    rc = kvstoreIterSkipExpired(pIter);
  }

  return rc;
}

/*
** Position a reverse iterator at the last (largest) key.
** For a reverse prefix iterator, positions at the last key with the prefix.
** Equivalent to kvstore_iterator_first() for forward iterators.
*/
static int kvstoreIterLastImpl(KVIterator *pIter){
  int res, rc;

  if( !pIter || !pIter->isValid ) return KVSTORE_ERROR;
  if( !pIter->reverse ) return KVSTORE_ERROR; /* direction mismatch */

  if( pIter->pPrefix ){
    KVStore *pKV = pIter->pCF->pKV;
    unsigned char *pSucc = (unsigned char *)sqlite3Malloc(pIter->nPrefix);
    if( !pSucc ) return KVSTORE_NOMEM;
    int nSucc = 0;
    int hasSucc = kvstorePrefixSuccessor(pIter->pPrefix, pIter->nPrefix, pSucc, &nSucc);

    if( hasSucc ){
      int isEof = 0;
      rc = kvstoreSeekBefore(pIter->pCur, pKV->pKeyInfo, pSucc, nSucc, &isEof);
      sqlite3_free(pSucc);
      if( rc != SQLITE_OK ){ pIter->eof = 1; return rc; }
      pIter->eof = isEof;  /* update eof before kvstoreIterCheckPrefix which checks it */
      if( pIter->eof || !kvstoreIterCheckPrefix(pIter) ){
        pIter->eof = 1;
        return KVSTORE_OK;
      }
    } else {
      /* Entire prefix is 0xFF bytes — no successor; fall back to BtreeLast
         and verify the last key actually starts with the prefix. */
      sqlite3_free(pSucc);
      rc = sqlite3BtreeLast(pIter->pCur, &res);
      if( rc != SQLITE_OK ){ pIter->eof = 1; return rc; }
      pIter->eof = res;
      if( pIter->eof || !kvstoreIterCheckPrefix(pIter) ){
        pIter->eof = 1;
        return KVSTORE_OK;
      }
    }
  } else {
    rc = sqlite3BtreeLast(pIter->pCur, &res);
    if( rc != SQLITE_OK ){ pIter->eof = 1; return rc; }
    pIter->eof = res;
  }

  if( !pIter->eof ){
    rc = kvstoreIterSkipExpiredReverse(pIter);
    if( rc != SQLITE_OK ) return rc;
  }
  return KVSTORE_OK;
}

/*
** Advance a reverse iterator to the previous (smaller) key.
** Equivalent to kvstore_iterator_next() for forward iterators.
** Sets eof=1 when the beginning (or prefix boundary) is reached.
*/
static int kvstoreIterPrevImpl(KVIterator *pIter){
  int rc;

  if( !pIter || !pIter->isValid ) return KVSTORE_ERROR;
  if( !pIter->reverse ) return KVSTORE_ERROR; /* direction mismatch */
  if( pIter->eof ) return KVSTORE_OK;

  rc = sqlite3BtreePrevious(pIter->pCur, 0);
  if( rc == SQLITE_DONE ){
    pIter->eof = 1;
    return KVSTORE_OK;
  }
  if( rc != SQLITE_OK ) return rc;

  /* Prefix boundary check for non-expired keys walking past the prefix. */
  if( pIter->pPrefix && !kvstoreIterCheckPrefix(pIter) ){
    pIter->eof = 1;
    return KVSTORE_OK;
  }

  return kvstoreIterSkipExpiredReverse(pIter);
}

/*
** Check if iterator is at end
*/
static int kvstoreIterEofImpl(KVIterator *pIter){
  if( !pIter || !pIter->isValid ){
    return 1;
  }
  return pIter->eof;
}

/*
** A write through the handle since the iterator last moved can save its
** cursor (SQLite releases the page, e.g. when the page splits).  Reading the
** payload without restoring it reads a page that no longer holds the row
** and fails with SQLITE_CORRUPT.  Restore it first.  Returns
** KVSTORE_NOTFOUND if the row itself is gone (deleted); the cursor is left
** so that the next kvstore_iterator_next / _prev still lands on the right
** row.  Caller holds pKV->pMutex.
*/
static int kvstoreIterRestore(KVIterator *pIter){
  int differentRow = 0, rc;
  if( !sqlite3BtreeCursorHasMoved(pIter->pCur) ) return KVSTORE_OK;
  rc = sqlite3BtreeCursorRestore(pIter->pCur, &differentRow);
  if( rc != SQLITE_OK ) return rc;
  return differentRow ? KVSTORE_NOTFOUND : KVSTORE_OK;
}

/*
** Get current key from iterator.
** Reads the encoded payload and extracts the key portion.
*/
static int kvstoreIterKeyImpl(KVIterator *pIter, void **ppKey, int *pnKey){
  int rc;

  if( !pIter || !pIter->isValid || !ppKey || !pnKey ){
    return KVSTORE_ERROR;
  }

  if( pIter->eof ){
    return KVSTORE_ERROR;
  }

  rc = kvstoreIterRestore(pIter);
  if( rc != KVSTORE_OK ) return rc;

  u32 payloadSz = kvstorePayloadSize(pIter->pCur);
  if( payloadSz < 4 ) return KVSTORE_CORRUPT;

  unsigned char hdr[4];
  rc = sqlite3BtreePayload(pIter->pCur, 0, 4, hdr);
  if( rc != SQLITE_OK ) return rc;

  int keyLen = kvstoreGetLen(hdr);
  if( keyLen <= 0 || 4 + keyLen > (int)payloadSz ) return KVSTORE_CORRUPT;

  if( pIter->nKeyBuf < keyLen ){
    void *pNew = sqlite3Realloc(pIter->pKeyBuf, keyLen);
    if( !pNew ) return KVSTORE_NOMEM;
    pIter->pKeyBuf = pNew;
    pIter->nKeyBuf = keyLen;
  }

  rc = sqlite3BtreePayload(pIter->pCur, 4, keyLen, pIter->pKeyBuf);
  if( rc != SQLITE_OK ) return rc;

  *ppKey = pIter->pKeyBuf;
  *pnKey = keyLen;

  return KVSTORE_OK;
}

/*
** Get current value from iterator.
** Reads the encoded payload and extracts the value portion.
*/
static int kvstoreIterValueImpl(KVIterator *pIter, void **ppValue, int *pnValue){
  int rc;

  if( !pIter || !pIter->isValid || !ppValue || !pnValue ){
    return KVSTORE_ERROR;
  }

  if( pIter->eof ){
    return KVSTORE_ERROR;
  }

  rc = kvstoreIterRestore(pIter);
  if( rc != KVSTORE_OK ) return rc;

  u32 payloadSz = kvstorePayloadSize(pIter->pCur);
  if( payloadSz < 4 ) return KVSTORE_CORRUPT;

  unsigned char hdr[4];
  rc = sqlite3BtreePayload(pIter->pCur, 0, 4, hdr);
  if( rc != SQLITE_OK ) return rc;

  int keyLen = kvstoreGetLen(hdr);
  int valLen = (int)payloadSz - 4 - keyLen;
  if( keyLen < 0 || valLen < 0 ) return KVSTORE_CORRUPT;

  if( valLen == 0 ){
    *ppValue = NULL;
    *pnValue = 0;
    return KVSTORE_OK;
  }

  if( pIter->nValBuf < valLen ){
    void *pNew = sqlite3Realloc(pIter->pValBuf, valLen);
    if( !pNew ) return KVSTORE_NOMEM;
    pIter->pValBuf = pNew;
    pIter->nValBuf = valLen;
  }

  rc = sqlite3BtreePayload(pIter->pCur, 4 + keyLen, valLen, pIter->pValBuf);
  if( rc != SQLITE_OK ) return rc;

  /* Decrypt in place in the iterator's reusable buffer: no per-row
  ** allocation and no second copy of the value. */
  if( pIter->pCF->pKV->bEncrypted && valLen > 0 ){
    if( valLen < SNKV_ENC_OVERHEAD ) return KVSTORE_CORRUPT;
    int nPlain = kvstoreEncDecryptInPlace((uint8_t *)pIter->pValBuf,
                                          pIter->pCF->pKV->aEncKey, valLen);
    if( nPlain < 0 ) return KVSTORE_AUTH_FAILED;
    valLen = nPlain;
  }

  *ppValue = pIter->pValBuf;
  *pnValue = valLen;

  return KVSTORE_OK;
}

/*
** Close an iterator
*/
void kvstore_iterator_close(KVIterator *pIter){
  KVStore *pKV;

  if( !pIter ){
    return;
  }

  pIter->isValid = 0;
  pKV = pIter->pCF ? pIter->pCF->pKV : NULL;

  if( pKV ) KV_ENTER(pKV);

  /* Closing the cursor releases pages in the shared page cache: do it
  ** under the handle mutex.  (pKV is NULL only for an iterator that
  ** kvstore_close() force-closed; its cursor is already freed.) */
  if( pIter->pCur ){
    kvstoreFreeCursor(pIter->pCur);
    pIter->pCur = NULL;
  }

  if( pKV ){

    /* Commit the read/write transaction this iterator started, but only if
    ** the store is not being torn down (closing=1 means kvstore_close() has
    ** already rolled back the transaction and closed every cursor). */
    if( pIter->ownsTrans && !pKV->closing ){
      kvstoreBtreeCommit(pKV);
      pKV->inTrans = 0;
    }
    pIter->ownsTrans = 0;

    /* Remove from the store's open-iterator list (skip if closing — the
    ** list was already cleared and pIter->pNext nulled by kvstore_close). */
    if( !pKV->closing ){
      KVIterator **pp = &pKV->pIterList;
      while( *pp && *pp != pIter ) pp = &(*pp)->pNext;
      if( *pp ) *pp = pIter->pNext;
    }
    pIter->pNext = NULL;

    KV_LEAVE(pKV);
  }

  /* pCF is nulled by kvstore_close() for force-closed iterators, so this
  ** path is only reached for iterators closed normally by the caller. */
  if( pIter->pCF ){
    kvstore_cf_close(pIter->pCF);
    pIter->pCF = NULL;
  }

  if( pIter->pKeyBuf ){
    sqlite3_free(pIter->pKeyBuf);
  }

  if( pIter->pValBuf ){
    sqlite3_free(pIter->pValBuf);
  }

  if( pIter->pPrefix ){
    sqlite3_free(pIter->pPrefix);
  }

  sqlite3_free(pIter);
}

/*
** Position the iterator at a target key.
**
** Forward iterator (reverse=0): positions at first key >= (pKey, nKey).
** Reverse iterator (reverse=1): positions at last  key <= (pKey, nKey).
**
** If a prefix filter is set, the seeked position is validated against it;
** if it falls outside the prefix range, eof is set immediately.
** Lazy TTL expiry is applied at the seeked position.
*/
static int kvstoreIterSeekImpl(KVIterator *pIter, const void *pKey, int nKey){
  KVStore *pKV;
  UnpackedRecord idxKey;
  Mem memField;
  int res = 0, rc;

  if( !pIter || !pIter->isValid || !pKey || nKey <= 0 ){
    return KVSTORE_ERROR;
  }

  pKV = pIter->pCF->pKV;

  memset(&idxKey, 0, sizeof(idxKey));
  memset(&memField, 0, sizeof(memField));
  idxKey.pKeyInfo   = pKV->pKeyInfo;
  idxKey.aMem       = &memField;
  idxKey.u.z        = (char *)pKey;
  idxKey.n          = nKey;
  idxKey.nField     = 1;
  idxKey.default_rc = 0;

  rc = sqlite3BtreeIndexMoveto(pIter->pCur, &idxKey, &res);
  if( rc != SQLITE_OK ){
    pIter->eof = 1;
    return rc;
  }

  if( !pIter->reverse ){
    /* Forward: seek to first key >= target.
    ** res < 0 means cursor is at a key < target — advance one step. */
    if( res < 0 ){
      rc = sqlite3BtreeNext(pIter->pCur, 0);
      if( rc == SQLITE_DONE ){
        pIter->eof = 1;
        return KVSTORE_OK;
      }
      if( rc != SQLITE_OK ){
        pIter->eof = 1;
        return rc;
      }
    }
    /* res >= 0: cursor is at key == target (0) or key > target (>0) — done. */
  } else {
    /* Reverse: seek to last key <= target.
    ** res > 0 means cursor is at a key > target — retreat one step. */
    if( res > 0 ){
      rc = sqlite3BtreePrevious(pIter->pCur, 0);
      if( rc == SQLITE_DONE ){
        pIter->eof = 1;
        return KVSTORE_OK;
      }
      if( rc != SQLITE_OK ){
        pIter->eof = 1;
        return rc;
      }
    }
    /* res <= 0: cursor is at key == target (0) or key < target (<0) — done. */
  }

  pIter->eof = sqlite3BtreeEof(pIter->pCur);

  /* Validate prefix constraint if any. */
  if( !pIter->eof && pIter->pPrefix && !kvstoreIterCheckPrefix(pIter) ){
    pIter->eof = 1;
    return KVSTORE_OK;
  }

  /* Apply lazy TTL expiry at the seeked position. */
  if( !pIter->eof ){
    if( pIter->reverse ){
      rc = kvstoreIterSkipExpiredReverse(pIter);
    } else {
      rc = kvstoreIterSkipExpired(pIter);
    }
    if( rc != SQLITE_OK ) return rc;
  }

  return KVSTORE_OK;
}

/*
** Values up to this many bytes are copied into the iterator when it moves,
** so kvstore_iterator_value() needs no lock.  Larger values are read on
** demand, so a key-only scan does not pay for copying them.
*/
#ifndef KVSTORE_ITER_PREFETCH_MAX
# define KVSTORE_ITER_PREFETCH_MAX 1024
#endif

/*
** Copy the current row into the iterator's buffers right after it moves
** (caller holds pKV->pMutex), so kvstore_iterator_key / _value can return
** it without taking the lock: one lock per row instead of three.  The key
** is copied when it is on the cursor's page; the value when it is also on
** the page, at most KVSTORE_ITER_PREFETCH_MAX bytes, and not encrypted
** (decrypting needs the key, which kvstore_reencrypt may change).
** Best effort: anything not copied (overflow, encrypted, a corrupt header,
** out of memory) is read under the lock on demand, which reports the error.
*/
static void kvstoreIterLoadRow(KVIterator *pIter){
  const unsigned char *a;
  u32 nLocal = 0, payloadSz;
  int keyLen, valLen;

  if( pIter->eof || !pIter->pCur ) return;
  if( sqlite3BtreeCursorHasMoved(pIter->pCur) ) return;   /* not on a row */
  payloadSz = kvstorePayloadSize(pIter->pCur);
  if( payloadSz < 4 ) return;
  a = (const unsigned char*)sqlite3BtreePayloadFetch(pIter->pCur, &nLocal);
  if( !a || nLocal < 4 ) return;
  keyLen = kvstoreGetLen(a);
  if( keyLen <= 0 || (u32)keyLen > payloadSz - 4 ) return;
  if( (u32)keyLen > nLocal - 4 ) return;          /* key on overflow pages */

  if( pIter->nKeyBuf < keyLen ){
    void *pNew = sqlite3Realloc(pIter->pKeyBuf, keyLen);
    if( !pNew ) return;
    pIter->pKeyBuf = pNew;
    pIter->nKeyBuf = keyLen;
  }
  memcpy(pIter->pKeyBuf, a + 4, keyLen);
  pIter->nCurKey  = keyLen;
  pIter->keyReady = 1;

  if( pIter->pCF->pKV->bEncrypted ) return;
  valLen = (int)(payloadSz - 4 - (u32)keyLen);
  if( valLen > KVSTORE_ITER_PREFETCH_MAX ) return;
  if( (u32)valLen > nLocal - 4 - (u32)keyLen ) return;   /* overflow pages */
  if( valLen > 0 ){
    if( pIter->nValBuf < valLen ){
      void *pNew = sqlite3Realloc(pIter->pValBuf, valLen);
      if( !pNew ) return;
      pIter->pValBuf = pNew;
      pIter->nValBuf = valLen;
    }
    memcpy(pIter->pValBuf, a + 4 + keyLen, valLen);
  }
  pIter->nCurVal  = valLen;
  pIter->valReady = 1;
}

/*
** Public iterator calls.  Moving the iterator (first/next/last/prev/seek)
** takes the handle mutex: an iterator reads the handle's shared B-tree and
** page cache, so it must not run at the same time as another thread's call
** on the same handle.  key/value return the row copied by the move without
** locking; eof takes no lock either.  That is safe because an iterator is
** used by one thread at a time.  key/value fall back to a locked read for
** rows the move did not copy.
** pIter->pCF is NULL once kvstore_close() has force-closed the iterator;
** the Impl then returns its closed-iterator result without touching pKV.
*/
static KVStore *kvstoreIterStore(KVIterator *pIter){
  return (pIter && pIter->pCF) ? pIter->pCF->pKV : NULL;
}

/* Common tail of the move calls: the old row is gone; copy the new one. */
static int kvstoreIterMoved(KVIterator *pIter, int rc){
  if( rc == SQLITE_OK ) kvstoreIterLoadRow(pIter);
  return rc;
}
#define KV_ITER_MOVE(pIter, CALL) do {                     \
  KVStore *pKV_ = kvstoreIterStore(pIter);                 \
  int rc_;                                                 \
  if( !pKV_ ) return CALL;                                 \
  KV_ENTER(pKV_);                                          \
  (pIter)->keyReady = (pIter)->valReady = 0;               \
  rc_ = kvstoreIterMoved((pIter), CALL);                   \
  KV_LEAVE(pKV_);                                          \
  return rc_;                                              \
} while(0)

int kvstore_iterator_first(KVIterator *pIter){
  KV_ITER_MOVE(pIter, kvstoreIterFirstImpl(pIter));
}
int kvstore_iterator_next(KVIterator *pIter){
  KV_ITER_MOVE(pIter, kvstoreIterNextImpl(pIter));
}
int kvstore_iterator_last(KVIterator *pIter){
  KV_ITER_MOVE(pIter, kvstoreIterLastImpl(pIter));
}
int kvstore_iterator_prev(KVIterator *pIter){
  KV_ITER_MOVE(pIter, kvstoreIterPrevImpl(pIter));
}
int kvstore_iterator_seek(KVIterator *pIter, const void *pKey, int nKey){
  KV_ITER_MOVE(pIter, kvstoreIterSeekImpl(pIter, pKey, nKey));
}
int kvstore_iterator_eof(KVIterator *pIter){
  /* No lock: reads only the iterator's own fields (an iterator is used by
  ** one thread at a time), and it is called once per row in scan loops. */
  return kvstoreIterEofImpl(pIter);
}
int kvstore_iterator_key(KVIterator *pIter, void **ppKey, int *pnKey){
  KVStore *pKV;
  int rc;
  if( pIter && pIter->isValid && !pIter->eof && pIter->keyReady
   && ppKey && pnKey ){
    *ppKey = pIter->pKeyBuf;
    *pnKey = pIter->nCurKey;
    return KVSTORE_OK;
  }
  pKV = kvstoreIterStore(pIter);
  if( !pKV ) return kvstoreIterKeyImpl(pIter, ppKey, pnKey);
  KV_ENTER(pKV);
  rc = kvstoreIterKeyImpl(pIter, ppKey, pnKey);
  if( rc == KVSTORE_OK ){ pIter->nCurKey = *pnKey; pIter->keyReady = 1; }
  KV_LEAVE(pKV);
  return rc;
}
int kvstore_iterator_value(KVIterator *pIter, void **ppValue, int *pnValue){
  KVStore *pKV;
  int rc;
  if( pIter && pIter->isValid && !pIter->eof && pIter->valReady
   && ppValue && pnValue ){
    *ppValue = pIter->nCurVal ? pIter->pValBuf : NULL;
    *pnValue = pIter->nCurVal;
    return KVSTORE_OK;
  }
  pKV = kvstoreIterStore(pIter);
  if( !pKV ) return kvstoreIterValueImpl(pIter, ppValue, pnValue);
  KV_ENTER(pKV);
  rc = kvstoreIterValueImpl(pIter, ppValue, pnValue);
  /* pValBuf now holds the (decrypted) value: later calls need no lock. */
  if( rc == KVSTORE_OK ){ pIter->nCurVal = *pnValue; pIter->valReady = 1; }
  KV_LEAVE(pKV);
  return rc;
}

/*
** Get statistics
*/
int kvstore_stats(KVStore *pKV, KVStoreStats *pStats){
  if( !pKV || !pStats ){
    return KVSTORE_ERROR;
  }

  KV_ENTER(pKV);

  if( pKV->closing ){
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  pStats->nPuts       = pKV->stats.nPuts;
  pStats->nGets       = pKV->stats.nGets;
  pStats->nDeletes    = pKV->stats.nDeletes;
  pStats->nIterations = pKV->stats.nIterations;
  pStats->nErrors     = pKV->stats.nErrors;
  pStats->nBytesRead    = pKV->stats.nBytesRead;
  pStats->nBytesWritten = pKV->stats.nBytesWritten;
  pStats->nWalCommits   = pKV->stats.nWalCommits;
  pStats->nCheckpoints  = pKV->stats.nCheckpoints;
  pStats->nTtlExpired   = pKV->stats.nTtlExpired;
  pStats->nTtlPurged    = pKV->stats.nTtlPurged;
  /* sqlite3BtreeLastPage returns the number of pages in the database file. */
  pStats->nDbPages    = (uint64_t)sqlite3BtreeLastPage(pKV->pBt);

  KV_LEAVE(pKV);

  return KVSTORE_OK;
}

/*
** Reset all cumulative counters in the stats struct (gauges like nDbPages
** are unaffected — they reflect current state, not cumulative totals).
*/
int kvstore_stats_reset(KVStore *pKV){
  if( !pKV ) return KVSTORE_ERROR;

  KV_ENTER(pKV);

  if( pKV->closing ){
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  pKV->stats.nPuts         = 0;
  pKV->stats.nGets         = 0;
  pKV->stats.nDeletes      = 0;
  pKV->stats.nIterations   = 0;
  pKV->stats.nErrors       = 0;
  pKV->stats.nBytesRead    = 0;
  pKV->stats.nBytesWritten = 0;
  pKV->stats.nWalCommits   = 0;
  pKV->stats.nCheckpoints  = 0;
  pKV->stats.nTtlExpired   = 0;
  pKV->stats.nTtlPurged    = 0;

  KV_LEAVE(pKV);
  return KVSTORE_OK;
}

/* ========== COUNT OPERATIONS ========== */

/*
** kvstore_cf_count — count the number of key-value pairs in column family pCF.
** Uses sqlite3BtreeCount which traverses page headers (O(pages) ~ O(N/100)),
** not individual keys (O(N)).  Counts include keys that have expired but have
** not yet been lazily deleted; call kvstore_cf_purge_expired() first for an
** exact live-key count.
**
** *pnCount is set to the entry count on success.
** Returns KVSTORE_OK on success, KVSTORE_ERROR on bad arguments or I/O error.
*/
int kvstore_cf_count(KVColumnFamily *pCF, int64_t *pnCount){
  int rc;
  if( !pCF || !pCF->pKV || !pnCount ) return KVSTORE_ERROR;
  *pnCount = 0;
  KVStore *pKV = pCF->pKV;

  KV_ENTER(pKV);

  if( pKV->closing ){
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }
  if( pKV->isCorrupted ){
    kvstoreSetError(pKV, "cannot count: database is corrupted");
    KV_LEAVE(pKV);
    return KVSTORE_CORRUPT;
  }

  /* Ensure a read transaction is active. */
  if( !pKV->inTrans ){
    rc = sqlite3BtreeBeginTrans(pKV->pBt, 0, 0);
    if( rc != SQLITE_OK ){
      KV_LEAVE(pKV);
      return rc;
    }
    pKV->inTrans = 1;
  }

  /* Use the cached read cursor — no extra allocation needed. */
  BtCursor *pCur = kvstoreGetReadCursor(pCF);
  if( !pCur ){
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  i64 nEntries = 0;
  rc = sqlite3BtreeCount(pKV->db, pCur, &nEntries);
  if( rc == SQLITE_OK ){
    *pnCount = (int64_t)nEntries;
  }

  KV_LEAVE(pKV);
  return (rc == SQLITE_OK) ? KVSTORE_OK : rc;
}

int kvstore_count(KVStore *pKV, int64_t *pnCount){
  if( !pKV || !pKV->pDefaultCF ) return KVSTORE_ERROR;
  return kvstore_cf_count(pKV->pDefaultCF, pnCount);
}

/*
** Perform database integrity check
*/
int kvstore_integrity_check(KVStore *pKV, char **pzErrMsg){
  int rc;
  Pgno *aRoot;
  int nRoot;
  int hadTrans = 0;
  int nErr = 0;
  char *zErr = NULL;

  if( !pKV ){
    return KVSTORE_ERROR;
  }

  if( pzErrMsg ){
    *pzErrMsg = NULL;
  }

  KV_ENTER(pKV);

  if( pKV->closing ){
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  if( !pKV->inTrans ){
    rc = sqlite3BtreeBeginTrans(pKV->pBt, 0, 0);
    if( rc != SQLITE_OK ){
      KV_LEAVE(pKV);
      return rc;
    }
    hadTrans = 1;
    pKV->inTrans = 1;
  }

  /* Build array of all root pages to check.
  ** Include page 1 (master/schema root), default CF root, metadata table root,
  ** plus every CF root page stored in the metadata table.  This prevents
  ** false "Page N: never used" warnings from the integrity checker.
  */
  {
    int nAlloc = 16;
    nRoot = 0;
    aRoot = (Pgno*)sqlite3MallocZero(nAlloc * sizeof(Pgno));
    if( !aRoot ){
      if( hadTrans ){ kvstoreBtreeCommit(pKV); pKV->inTrans = 0; }
      KV_LEAVE(pKV);
      return KVSTORE_NOMEM;
    }

    /* Page 1 is always used (file header / master page) */
    aRoot[nRoot++] = 1;
    aRoot[nRoot++] = (Pgno)pKV->pDefaultCF->iTable;
    if( pKV->iMetaTable ){
      aRoot[nRoot++] = (Pgno)pKV->iMetaTable;
    }

    /* Scan metadata table to find all CF root pages */
    if( pKV->iMetaTable ){
      BtCursor *pCur = kvstoreAllocCursor();
      if( pCur ){
        rc = sqlite3BtreeCursor(pKV->pBt, pKV->iMetaTable, 0, 0, pCur);
        if( rc == SQLITE_OK ){
          int res;
          rc = sqlite3BtreeFirst(pCur, &res);
          while( rc == SQLITE_OK && !res ){
            u32 payloadSz = kvstorePayloadSize(pCur);
            if( payloadSz >= 8 ){
              unsigned char hdr[4];
              rc = sqlite3BtreePayload(pCur, 0, 4, hdr);
              if( rc == SQLITE_OK ){
                int nameLen = kvstoreGetLen(hdr);
                /* Bounds check in i64 first: a corrupt length near INT_MAX
                ** would overflow 4 + nameLen as an int. */
                if( nameLen >= 0 && 4 + (i64)nameLen + 4 <= (i64)payloadSz ){
                  int rootOff = 4 + nameLen;
                  unsigned char rootBytes[4];
                  rc = sqlite3BtreePayload(pCur, rootOff, 4, rootBytes);
                  if( rc == SQLITE_OK ){
                    int iRoot = kvstoreGetLen(rootBytes);
                    Pgno cfRoot = iRoot > 0 ? (Pgno)iRoot : 0;
                    if( cfRoot > 0 ){
                      if( nRoot >= nAlloc ){
                        nAlloc *= 2;
                        Pgno *aNew = sqlite3Realloc(aRoot, nAlloc*sizeof(Pgno));
                        if( !aNew ){ rc = SQLITE_NOMEM; break; }
                        aRoot = aNew;
                      }
                      aRoot[nRoot++] = cfRoot;
                    }
                  }
                }
              }
            }
            rc = sqlite3BtreeNext(pCur, 0);
            if( rc == SQLITE_DONE ){ rc = SQLITE_OK; break; }
          }
        }
        kvstoreFreeCursor(pCur);
      }
    }
  }

  /* Run the integrity check */
  rc = sqlite3BtreeIntegrityCheck(
    pKV->db,
    pKV->pBt,
    aRoot,       /* root pages */
    0,           /* aCnt (entry count output – not needed) */
    nRoot,       /* number of roots */
    100,         /* max errors to report */
    &nErr,       /* OUT: error count */
    &zErr        /* OUT: error message */
  );

  sqlite3_free(aRoot);

  if( hadTrans ){
    kvstoreBtreeCommit(pKV);
    pKV->inTrans = 0;
  }

  if( nErr > 0 && zErr ){
    pKV->isCorrupted = 1;
    kvstoreSetError(pKV, "integrity check failed: %s", zErr);
    if( pzErrMsg ){
      *pzErrMsg = zErr;
    }else{
      sqlite3_free(zErr);
    }
    KV_LEAVE(pKV);
    return KVSTORE_CORRUPT;
  }

  if( zErr ) sqlite3_free(zErr);

  KV_LEAVE(pKV);
  return KVSTORE_OK;
}

/*
** Synchronize database to disk.
** fsyncs the WAL (or rollback journal) and the database file so every
** committed transaction survives a power loss, whatever the synchronous
** setting.  Refused while an explicit write transaction is open.
*/
int kvstore_sync(KVStore *pKV){
  int rc = SQLITE_OK;

  if( !pKV ){
    return KVSTORE_ERROR;
  }

  KV_ENTER(pKV);

  if( pKV->closing ){
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  if( pKV->isCorrupted ){
    kvstoreSetError(pKV, "cannot sync: database is corrupted");
    KV_LEAVE(pKV);
    return KVSTORE_CORRUPT;
  }

  if( pKV->inTrans == 2 ){
    /* An explicit write transaction (opened via kvstore_begin) is active.
    ** It belongs to the caller — committing it here to "sync" would make
    ** their in-progress writes durable and unrollbackable behind their
    ** back. Require them to commit or rollback first. */
    kvstoreSetError(pKV, "cannot sync: an explicit transaction is active; "
                          "commit or rollback first");
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  /* Every committed transaction lives either in the WAL file (WAL mode) or
  ** in the database file (rollback-journal mode).  With synchronous=OFF, or
  ** NORMAL in WAL mode, commits do not fsync, so force both files to stable
  ** storage here.  Files that are not open (in-memory store, no WAL yet)
  ** are skipped. */
  {
    Pager *pPager = sqlite3BtreePager(pKV->pBt);
    sqlite3_file *pJrnl = sqlite3PagerJrnlFile(pPager);
    sqlite3_file *pDb   = sqlite3PagerFile(pPager);
    if( pJrnl && pJrnl->pMethods ){
      rc = sqlite3OsSync(pJrnl, SQLITE_SYNC_NORMAL);
    }
    if( rc == SQLITE_OK && pDb && pDb->pMethods ){
      rc = sqlite3OsSync(pDb, SQLITE_SYNC_NORMAL);
    }
    if( rc != SQLITE_OK ){
      kvstoreCheckCorruption(pKV, rc);
      kvstoreSetError(pKV, "sync failed: error %d", rc);
    }
  }

  KV_LEAVE(pKV);
  return rc;
}

/*
** Run incremental vacuum, freeing up to nPage pages.
** Pass nPage=0 to free all unused pages.
*/
int kvstore_incremental_vacuum(KVStore *pKV, int nPage){
  int rc;

  if( !pKV ){
    return KVSTORE_ERROR;
  }

  KV_ENTER(pKV);

  if( pKV->closing ){
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  if( pKV->isCorrupted ){
    kvstoreSetError(pKV, "cannot vacuum: database is corrupted");
    KV_LEAVE(pKV);
    return KVSTORE_CORRUPT;
  }

  /* Open iterators need no check: incremental vacuum saves every cursor's
  ** position (saveAllCursors) before moving pages and never moves a root
  ** page, so an iterator re-seeks to its key on its next step.  (Dropping a
  ** CF is different: it can move another table's root page.) */

  /* Begin a write transaction unless the caller already has one.  The
  ** persistent read transaction is ended properly (cached read cursors
  ** invalidated first) rather than upgraded in place, and it is restored
  ** afterwards on both the success and the failure path. */
  int autoTrans = 0;
  rc = kvstoreEnsureWrite(pKV, &autoTrans);
  if( rc != SQLITE_OK ){
    kvstoreCheckCorruption(pKV, rc);
    kvstoreSetError(pKV, "failed to begin transaction for vacuum: error %d", rc);
    KV_LEAVE(pKV);
    return rc;
  }

  /* Run incremental vacuum steps */
  if( nPage <= 0 ){
    /* Free all unused pages */
    do {
      rc = sqlite3BtreeIncrVacuum(pKV->pBt);
    } while( rc == SQLITE_OK );
  }else{
    int i;
    for( i = 0; i < nPage; i++ ){
      rc = sqlite3BtreeIncrVacuum(pKV->pBt);
      if( rc != SQLITE_OK ) break;
    }
  }
  if( rc == SQLITE_DONE ) rc = SQLITE_OK;

  if( rc != SQLITE_OK ){
    kvstoreCheckCorruption(pKV, rc);
    kvstoreSetError(pKV, "incremental vacuum failed: error %d", rc);
    (void)kvstoreFinishWrite(pKV, autoTrans, rc);
    KV_LEAVE(pKV);
    return rc;
  }

  rc = kvstoreFinishWrite(pKV, autoTrans, rc);
  if( rc != SQLITE_OK ){
    kvstoreCheckCorruption(pKV, rc);
    kvstoreSetError(pKV, "failed to commit vacuum: error %d", rc);
  }

  KV_LEAVE(pKV);
  return rc;
}

/*
** List all column families
*/
int kvstore_cf_list(KVStore *pKV, char ***pazNames, int *pnCount){
  int rc;
  BtCursor *pCur = NULL;
  int autoTrans = 0;
  char **azNames = NULL;
  int nCount = 0;
  int nAlloc = 8;

  if( !pKV || !pazNames || !pnCount ){
    return KVSTORE_ERROR;
  }

  *pazNames = NULL;
  *pnCount = 0;

  azNames = (char**)sqlite3MallocZero(nAlloc * sizeof(char*));
  if( !azNames ){
    return KVSTORE_NOMEM;
  }

  KV_ENTER(pKV);

  if( pKV->closing ){
    KV_LEAVE(pKV);
    sqlite3_free(azNames);
    return KVSTORE_ERROR;
  }

  if( !pKV->inTrans ){
    rc = sqlite3BtreeBeginTrans(pKV->pBt, 0, 0);
    if( rc != SQLITE_OK ){
      KV_LEAVE(pKV);
      sqlite3_free(azNames);
      return rc;
    }
    autoTrans = 1;
    pKV->inTrans = 1;
  }

  pCur = kvstoreAllocCursor();
  if( !pCur ){
    if( autoTrans ){ kvstoreBtreeRollback(pKV); pKV->inTrans = 0; }
    KV_LEAVE(pKV);
    sqlite3_free(azNames);
    return SQLITE_NOMEM;
  }
  rc = sqlite3BtreeCursor(pKV->pBt, pKV->iMetaTable, 0, 0, pCur);
  if( rc != SQLITE_OK ){
    kvstoreFreeCursor(pCur);
    if( autoTrans ){ kvstoreBtreeRollback(pKV); pKV->inTrans = 0; }
    KV_LEAVE(pKV);
    sqlite3_free(azNames);
    return rc;
  }

  int res;
  rc = sqlite3BtreeFirst(pCur, &res);

  while( rc == SQLITE_OK && !res ){
    /* Read payload to extract name */
    u32 payloadSz = kvstorePayloadSize(pCur);
    if( payloadSz >= 4 ){
      unsigned char hdr[4];
      rc = sqlite3BtreePayload(pCur, 0, 4, hdr);
      if( rc != SQLITE_OK ) break;

      int nameLen = kvstoreGetLen(hdr);
      if( nameLen > 0 && 4 + (i64)nameLen <= (i64)payloadSz ){
        char *name = (char*)sqlite3Malloc(nameLen + 1);
        if( !name ){ rc = KVSTORE_NOMEM; break; }

        rc = sqlite3BtreePayload(pCur, 4, nameLen, name);
        if( rc != SQLITE_OK ){ sqlite3_free(name); break; }
        name[nameLen] = '\0';

        /* Skip internal reserved CFs (names starting with "__" or "_snkv_"). */
        if( (nameLen >= 2 && name[0]=='_' && name[1]=='_') ||
            strncmp(name, "_snkv_", 6)==0 ){
          sqlite3_free(name);
        } else {
          if( nCount >= nAlloc ){
            nAlloc *= 2;
            char **azNew = (char**)sqlite3Realloc(azNames, nAlloc * sizeof(char*));
            if( !azNew ){ sqlite3_free(name); rc = KVSTORE_NOMEM; break; }
            azNames = azNew;
          }
          azNames[nCount++] = name;
        }
      }
    }

    rc = sqlite3BtreeNext(pCur, 0);
    if( rc == SQLITE_DONE ){
      rc = SQLITE_OK;
      break;
    }
  }

  kvstoreFreeCursor(pCur);

  if( autoTrans ){
    kvstoreBtreeCommit(pKV);
    pKV->inTrans = 0;
  }

  KV_LEAVE(pKV);

  if( rc != KVSTORE_OK ){
    int i;
    for(i = 0; i < nCount; i++){
      sqlite3_free(azNames[i]);
    }
    sqlite3_free(azNames);
    return rc;
  }

  *pazNames = azNames;
  *pnCount = nCount;

  return KVSTORE_OK;
}

/* Point one open handle (and its TTL sub-CFs) at the new root if it used
** the moved one.  Its cached cursor was opened on the old root: drop it.
** Each move is logged in aRootUndo first, so a rollback of this transaction
** can point the handle back; if the log cannot grow, nothing is changed and
** SQLITE_NOMEM is returned (the caller rolls the drop back). */
static int kvstoreRetargetCF(KVStore *pKV, KVColumnFamily *pCF, int iFrom, int iTo){
  KVColumnFamily *ap[3];
  int i;
  if( !pCF ) return SQLITE_OK;
  ap[0] = pCF; ap[1] = pCF->pTtlKeyCF; ap[2] = pCF->pTtlExpiryCF;
  for( i = 0; i < 3; i++ ){
    if( ap[i] && ap[i]->iTable == iFrom ){
      if( pKV->nRootUndo >= pKV->nRootUndoAlloc ){
        int n = pKV->nRootUndoAlloc ? pKV->nRootUndoAlloc*2 : 4;
        struct KVRootMove *a = sqlite3_realloc(pKV->aRootUndo, n*(int)sizeof(*a));
        if( !a ) return SQLITE_NOMEM;
        pKV->aRootUndo = a; pKV->nRootUndoAlloc = n;
      }
      pKV->aRootUndo[pKV->nRootUndo].pCF  = ap[i];
      pKV->aRootUndo[pKV->nRootUndo].iOld = iFrom;
      pKV->nRootUndo++;
      if( ap[i]->pReadCur ){ kvstoreFreeCursor(ap[i]->pReadCur); ap[i]->pReadCur = NULL; }
      ap[i]->iTable = iTo;
    }
  }
  return SQLITE_OK;
}

/*
** After sqlite3BtreeDropTable frees root page iDropped and reports iMoved,
** the table that lived at iMoved now lives at iDropped.  Rewrite its
** metadata row, then re-point the open handles that used it.
**
** Returns SQLITE_OK, or an error (out of memory, I/O, or SQLITE_CORRUPT if
** no metadata row names iMoved).  On error the caller MUST roll the
** transaction back: the table has already moved, so committing would leave
** the metadata pointing at a page that is no longer its root.  Handles are
** only re-pointed after the metadata update succeeded, and every move is
** logged for rollback.
** Caller must hold pKV->pMutex and be in a write transaction.
*/
static int kvstoreFixMovedTableRoot(KVStore *pKV, int iDropped, int iMoved){
  int i;
  if( iMoved == 0 ) return SQLITE_OK;

  BtCursor *pCur = kvstoreAllocCursor();
  if( !pCur ) return SQLITE_NOMEM;
  int rc = sqlite3BtreeCursor(pKV->pBt, pKV->iMetaTable, 1, 0, pCur);
  if( rc != SQLITE_OK ){ kvstoreFreeCursor(pCur); return rc; }
  int res = 0, found = 0;
  rc = sqlite3BtreeFirst(pCur, &res);
  while( rc == SQLITE_OK && res == 0 ){
    u32 sz = kvstorePayloadSize(pCur);
    if( (int)sz >= 4 + 1 + 4 ){   /* at least 4-byte len + 1-char name + 4-byte root */
      unsigned char rootBytes[4];
      rc = sqlite3BtreePayload(pCur, sz - 4, 4, rootBytes);
      if( rc != SQLITE_OK ) break;
      int storedRoot = kvstoreGetLen(rootBytes);
      if( storedRoot == iMoved ){
        unsigned char *pBuf = sqlite3Malloc(sz);
        if( !pBuf ){ rc = SQLITE_NOMEM; break; }
        rc = sqlite3BtreePayload(pCur, 0, sz, pBuf);
        if( rc == SQLITE_OK ){
          pBuf[sz-4] = (iDropped>>24)&0xFF;
          pBuf[sz-3] = (iDropped>>16)&0xFF;
          pBuf[sz-2] = (iDropped>> 8)&0xFF;
          pBuf[sz-1] =  iDropped     &0xFF;
          i64 rowid = sqlite3BtreeIntegerKey(pCur);
          BtreePayload payload;
          memset(&payload, 0, sizeof(payload));
          payload.nKey  = rowid;
          payload.pData = pBuf;
          payload.nData = (int)sz;
          rc = sqlite3BtreeInsert(pCur, &payload, 0, 0);
        }
        sqlite3_free(pBuf);
        found = 1;
        break;
      }
    }
    rc = sqlite3BtreeNext(pCur, 0);
  }
  if( rc == SQLITE_DONE ) rc = SQLITE_OK;
  kvstoreFreeCursor(pCur);
  if( rc == SQLITE_OK && !found ) rc = SQLITE_CORRUPT;
  if( rc != SQLITE_OK ) return rc;

  /* Open handles cache the root page number; the one that was moved must
  ** follow it, or its next operation reads a page that is no longer its
  ** root (KVSTORE_CORRUPT). */
  rc = kvstoreRetargetCF(pKV, pKV->pDefaultCF, iMoved, iDropped);
  for( i = 0; rc == SQLITE_OK && i < pKV->nCF; i++ ){
    rc = kvstoreRetargetCF(pKV, pKV->apCF[i], iMoved, iDropped);
  }
  return rc;
}

/*
** Drop a single hidden CF by name within an existing write transaction.
** Caller must hold pKV->pMutex and be in a write transaction (inTrans==2).
** Returns KVSTORE_NOTFOUND if no such CF exists (callers that only clean up
** may ignore it).
*/
static int kvstoreDropHiddenCFNoLock(KVStore *pKV, const char *zName){
  int nNameLen = (int)strlen(zName);
  BtCursor *pCur = kvstoreAllocCursor();
  if( !pCur ) return SQLITE_NOMEM;

  int rc = sqlite3BtreeCursor(pKV->pBt, pKV->iMetaTable, 1, 0, pCur);
  if( rc != SQLITE_OK ){ kvstoreFreeCursor(pCur); return rc; }

  int found = 0;
  i64 foundRowid = 0;
  rc = kvstoreMetaSeekKey(pCur, zName, nNameLen, &found, &foundRowid);
  if( rc != SQLITE_OK || !found ){
    kvstoreFreeCursor(pCur);
    return rc != SQLITE_OK ? rc : KVSTORE_NOTFOUND;
  }

  int res = 0;
  rc = sqlite3BtreeTableMoveto(pCur, foundRowid, 0, &res);
  if( rc != SQLITE_OK || res != 0 ){
    kvstoreFreeCursor(pCur);
    return rc != SQLITE_OK ? rc : KVSTORE_CORRUPT;
  }

  u32 payloadSz = kvstorePayloadSize(pCur);
  if( (int)payloadSz < 4 + nNameLen + 4 ){
    kvstoreFreeCursor(pCur);
    return KVSTORE_CORRUPT;
  }

  unsigned char tableRootBytes[4];
  rc = sqlite3BtreePayload(pCur, 4 + nNameLen, 4, tableRootBytes);
  if( rc != SQLITE_OK ){ kvstoreFreeCursor(pCur); return rc; }

  int iTable = kvstoreGetLen(tableRootBytes);

  rc = kvstoreMetaWriteTombstone(pCur, foundRowid);
  kvstoreFreeCursor(pCur);
  if( rc != SQLITE_OK ) return rc;

  /* Cached cursors may sit on the table about to be moved into iTable. */
  kvstoreInvalidateReadCursors(pKV);
  int iMoved = 0;
  rc = sqlite3BtreeDropTable(pKV->pBt, iTable, &iMoved);
  if( rc != SQLITE_OK ) return rc;
  rc = kvstoreFixMovedTableRoot(pKV, iTable, iMoved);
  if( rc != SQLITE_OK ) return rc;      /* caller rolls back */

  u32 cfCount = 0;
  sqlite3BtreeGetMeta(pKV->pBt, META_CF_COUNT, &cfCount);
  if( cfCount > 0 ) cfCount--;
  return sqlite3BtreeUpdateMeta(pKV->pBt, META_CF_COUNT, cfCount);
}

/*
** Drop several hidden CFs in one write transaction (used by the vector store).
** Names that do not exist are skipped.  Fails with KVSTORE_BUSY if a handle
** to one of them is still open or any iterator is open (a drop can move
** another table's root page, which an open iterator's cursor cannot follow).
*/
int kvstoreDropInternalCFs(KVStore *pKV, const char **azName, int nName){
  int i, j, rc, autoTrans = 0;
  if( !pKV || !azName || nName < 0 ) return KVSTORE_ERROR;

  KV_ENTER(pKV);
  if( pKV->closing ){ KV_LEAVE(pKV); return KVSTORE_ERROR; }
  if( pKV->pIterList ){
    kvstoreSetError(pKV, "cannot drop column families while an iterator is open");
    KV_LEAVE(pKV);
    return KVSTORE_BUSY;
  }
  for( i = 0; i < nName; i++ ){
    for( j = 0; j < pKV->nCF; j++ ){
      if( pKV->apCF[j] && strcmp(pKV->apCF[j]->zName, azName[i])==0 ){
        kvstoreSetError(pKV, "cannot drop \"%s\": handle still open", azName[i]);
        KV_LEAVE(pKV);
        return KVSTORE_BUSY;
      }
    }
  }

  rc = kvstoreEnsureWrite(pKV, &autoTrans);
  if( rc != KVSTORE_OK ){ KV_LEAVE(pKV); return rc; }
  for( i = 0; i < nName && rc == KVSTORE_OK; i++ ){
    rc = kvstoreDropHiddenCFNoLock(pKV, azName[i]);
    if( rc == KVSTORE_NOTFOUND ) rc = KVSTORE_OK;
  }
  rc = kvstoreFinishWrite(pKV, autoTrans, rc);
  KV_LEAVE(pKV);
  return rc;
}

/*
** Drop a column family
*/
int kvstore_cf_drop(KVStore *pKV, const char *zName){
  int rc;
  BtCursor *pCur = NULL;
  int autoTrans = 0;
  i64 nNameLen;
  u32 cfCount;
  int iTable;
  int iMoved = 0;

  if( !pKV || !zName ){
    if( pKV ){
      KV_ENTER(pKV);
      kvstoreSetError(pKV, "invalid parameters to cf_drop");
      KV_LEAVE(pKV);
    }
    return KVSTORE_ERROR;
  }

  /* Cannot drop default CF */
  if( strcmp(zName, DEFAULT_CF_NAME) == 0 ){
    KV_ENTER(pKV);
    kvstoreSetError(pKV, "cannot drop default column family");
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  /* Cannot drop internal CFs via the public API */
  if( (zName[0]=='_' && zName[1]=='_') || strncmp(zName, "_snkv_", 6)==0 ){
    KV_ENTER(pKV);
    kvstoreSetError(pKV, "column family names starting with \"__\" or \"_snkv_\" are reserved");
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  nNameLen = strlen(zName);

  KV_ENTER(pKV);

  if( pKV->closing ){
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  /* Refuse to drop a CF that still has open handles. */
  for( int i = 0; i < pKV->nCF; i++ ){
    if( pKV->apCF[i] && strcmp(pKV->apCF[i]->zName, zName)==0 ){
      kvstoreSetError(pKV, "cannot drop \"%s\": handle still open", zName);
      KV_LEAVE(pKV);
      return KVSTORE_BUSY;
    }
  }

  /* Dropping can move another table's root page (auto-vacuum).  Open
  ** handles are re-pointed (kvstoreFixMovedTableRoot), but an iterator's
  ** cursor cannot follow, so refuse while any iterator is open. */
  if( pKV->pIterList ){
    kvstoreSetError(pKV, "cannot drop \"%s\": an iterator is open", zName);
    KV_LEAVE(pKV);
    return KVSTORE_BUSY;
  }

  /* Start write transaction (release persistent read first if active). */
  if( pKV->inTrans != 2 ){
    if( pKV->inTrans == 1 ){
      kvstoreInvalidateReadCursors(pKV);
      kvstoreBtreeCommit(pKV);
      pKV->inTrans = 0;
    }
    rc = sqlite3BtreeBeginTrans(pKV->pBt, 1, 0);
    if( rc != SQLITE_OK ){
      kvstoreRestorePersistentRead(pKV);
      KV_LEAVE(pKV);
      return rc;
    }
    autoTrans = 1;
    pKV->inTrans = 2;
  }

  /* Find CF in metadata table */
  pCur = kvstoreAllocCursor();
  if( !pCur ){
    if( autoTrans ){ kvstoreBtreeRollback(pKV); pKV->inTrans = 0; }
    KV_LEAVE(pKV);
    return SQLITE_NOMEM;
  }
  rc = sqlite3BtreeCursor(pKV->pBt, pKV->iMetaTable, 1, 0, pCur);
  if( rc != SQLITE_OK ){
    kvstoreFreeCursor(pCur);
    if( autoTrans ){ kvstoreBtreeRollback(pKV); pKV->inTrans = 0; }
    KV_LEAVE(pKV);
    return rc;
  }

  int found = 0;
  i64 foundRowid = 0;
  rc = kvstoreMetaSeekKey(pCur, zName, (int)nNameLen, &found, &foundRowid);
  if( rc != SQLITE_OK || !found ){
    kvstoreFreeCursor(pCur);
    if( autoTrans ){ kvstoreBtreeCommit(pKV); pKV->inTrans = 0; }
    KV_LEAVE(pKV);
    return (rc == SQLITE_OK) ? KVSTORE_NOTFOUND : rc;
  }

  /* Read the table root from payload */
  {
    int res = 0;
    rc = sqlite3BtreeTableMoveto(pCur, foundRowid, 0, &res);
    if( rc != SQLITE_OK || res != 0 ){
      kvstoreFreeCursor(pCur);
      if( autoTrans ){ kvstoreBtreeRollback(pKV); pKV->inTrans = 0; }
      KV_LEAVE(pKV);
      return KVSTORE_CORRUPT;
    }
  }

  u32 payloadSz = kvstorePayloadSize(pCur);
  if( (int)payloadSz < 4 + (int)nNameLen + 4 ){
    kvstoreFreeCursor(pCur);
    if( autoTrans ){ kvstoreBtreeRollback(pKV); pKV->inTrans = 0; }
    KV_LEAVE(pKV);
    return KVSTORE_CORRUPT;
  }

  unsigned char tableRootBytes[4];
  rc = sqlite3BtreePayload(pCur, 4 + (int)nNameLen, 4, tableRootBytes);
  if( rc != SQLITE_OK ){
    kvstoreFreeCursor(pCur);
    if( autoTrans ){ kvstoreBtreeRollback(pKV); pKV->inTrans = 0; }
    KV_LEAVE(pKV);
    return rc;
  }

  iTable = kvstoreGetLen(tableRootBytes);

  /* Write tombstone in metadata table — preserves probe chain for sibling CFs. */
  rc = kvstoreMetaWriteTombstone(pCur, foundRowid);
  kvstoreFreeCursor(pCur);
  pCur = NULL;

  if( rc != SQLITE_OK ){
    if( autoTrans ){
      kvstoreBtreeRollback(pKV);
      pKV->inTrans = 0;
      if( sqlite3BtreeBeginTrans(pKV->pBt, 0, 0) == SQLITE_OK ) pKV->inTrans = 1;
    }
    KV_LEAVE(pKV);
    return rc;
  }

  /* Drop the actual table.  Cached cursors may sit on the table that gets
  ** moved into iTable, so close them first. */
  kvstoreInvalidateReadCursors(pKV);
  rc = sqlite3BtreeDropTable(pKV->pBt, iTable, &iMoved);
  if( rc != SQLITE_OK ){
    if( autoTrans ){
      kvstoreBtreeRollback(pKV);
      pKV->inTrans = 0;
      if( sqlite3BtreeBeginTrans(pKV->pBt, 0, 0) == SQLITE_OK ) pKV->inTrans = 1;
    }
    kvstoreSetError(pKV, "failed to drop table: error %d", rc);
    KV_LEAVE(pKV);
    return rc;
  }
  /* From here on every step must succeed or the whole drop is rolled back:
  ** a table has moved, and committing half of the bookkeeping would leave
  ** metadata pointing at the wrong page. */
  rc = kvstoreFixMovedTableRoot(pKV, iTable, iMoved);

  /* Drop hidden TTL index CFs if they exist (absent is fine). */
  if( rc == SQLITE_OK ){
    char zKeyName[SNKV_TTL_NAME_BUFLEN], zExpName[SNKV_TTL_NAME_BUFLEN];
    snprintf(zKeyName, SNKV_TTL_NAME_BUFLEN, "%s%s", SNKV_TTL_KEY_PREFIX, zName);
    snprintf(zExpName, SNKV_TTL_NAME_BUFLEN, "%s%s", SNKV_TTL_EXP_PREFIX, zName);
    rc = kvstoreDropHiddenCFNoLock(pKV, zKeyName);
    if( rc == KVSTORE_NOTFOUND ) rc = SQLITE_OK;
    if( rc == SQLITE_OK ){
      rc = kvstoreDropHiddenCFNoLock(pKV, zExpName);
      if( rc == KVSTORE_NOTFOUND ) rc = SQLITE_OK;
    }
  }

  /* Update CF count */
  if( rc == SQLITE_OK ){
    sqlite3BtreeGetMeta(pKV->pBt, META_CF_COUNT, &cfCount);
    if( cfCount > 0 ) cfCount--;
    rc = sqlite3BtreeUpdateMeta(pKV->pBt, META_CF_COUNT, cfCount);
  }

  if( rc != SQLITE_OK ){
    kvstoreCheckCorruption(pKV, rc);
    kvstoreSetError(pKV, "failed to drop column family: error %d%s", rc,
                    autoTrans ? "" : "; roll back the transaction");
    if( autoTrans ){
      kvstoreBtreeRollback(pKV);
      pKV->inTrans = 0;
      if( sqlite3BtreeBeginTrans(pKV->pBt, 0, 0) == SQLITE_OK ) pKV->inTrans = 1;
    }
    KV_LEAVE(pKV);
    return rc;
  }

  if( autoTrans ){
    rc = kvstoreBtreeCommit(pKV);
    pKV->inTrans = 0;
    if( rc == SQLITE_OK && sqlite3BtreeBeginTrans(pKV->pBt, 0, 0) == SQLITE_OK ){
      pKV->inTrans = 1;
    }
  }

  KV_LEAVE(pKV);

  return rc;
}

/* ======================================================================
** TTL public API — per-CF dual-index design
**
** Storage layout per user CF <X>:
**   __snkv_ttl_k__<X>:  user_key → 8-byte BE int64 expire_ms
**   __snkv_ttl_e__<X>:  [8-byte BE expire_ms][user_key] → empty
**
** The TTL index CFs for <X> are created lazily on the first
** kvstore_cf_put_ttl() call on CF <X>.  CFs that never use TTL pay
** zero overhead (hasTtl == 0, pTtlKeyCF == NULL, pTtlExpiryCF == NULL).
**
** The expiry CF's sort order (8-byte BE expire_ms prefix) lets
** kvstore_cf_purge_expired stop at the first unexpired entry — O(expired).
** ====================================================================== */

/*
** kvstore_cf_put_ttl — insert or update a key with an expiry time in CF pCF.
**   expire_ms > 0  — absolute expiry in ms since Unix epoch.
**   expire_ms == 0 — write key without TTL (removes any existing TTL entry).
** Both the data write and the TTL index writes are in one atomic transaction.
*/
int kvstore_cf_put_ttl(
  KVColumnFamily *pCF,
  const void *pKey, int nKey,
  const void *pValue, int nValue,
  int64_t expire_ms
){
  int rc, autoTrans = 0;
  if( !pCF || !pCF->pKV ) return KVSTORE_ERROR;
  KVStore *pKV = pCF->pKV;

  KV_ENTER(pKV);

  if( pKV->closing ){
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }
  if( pKV->isCorrupted ){
    kvstoreSetError(pKV, "cannot put_ttl: database is corrupted");
    KV_LEAVE(pKV);
    return KVSTORE_CORRUPT;
  }
  rc = kvstoreValidateKeyValue(pKV, pKey, nKey, pValue, nValue);
  if( rc != KVSTORE_OK ){
    KV_LEAVE(pKV);
    return rc;
  }

  if( pKV->inTrans != 2 ){
    if( pKV->inTrans == 1 ){
      kvstoreInvalidateReadCursors(pKV);
      kvstoreBtreeCommit(pKV); pKV->inTrans = 0;
    }
    rc = sqlite3BtreeBeginTrans(pKV->pBt, 1, 0);
    if( rc != SQLITE_OK ){
      kvstoreRestorePersistentRead(pKV);
      KV_LEAVE(pKV);
      return rc;
    }
    autoTrans = 1;
    pKV->inTrans = 2;
  }

  /* Lazily create TTL index CFs (within the current write tx). */
  rc = kvstoreGetOrCreateTtlCFs(pCF);
  if( rc != KVSTORE_OK ){
    if( autoTrans ){
      kvstoreBtreeRollback(pKV); pKV->inTrans = 0;
      if( sqlite3BtreeBeginTrans(pKV->pBt, 0, 0) == SQLITE_OK ) pKV->inTrans = 1;
    }
    KV_LEAVE(pKV);
    return rc;
  }

  /* Write data. */
  rc = kvstoreRawBtreePut(pKV, pCF->iTable, pKey, nKey, pValue, nValue);
  if( rc == SQLITE_OK ){
    pKV->stats.nPuts++;
    pKV->stats.nBytesWritten += (u64)nKey + (u64)nValue;

    /* Remove old TTL entries (need old expireMs to delete from expiry CF). */
    void *pOldTtl = NULL; int nOldTtl = 0;
    kvstoreRawBtreeGetPlain(pKV, pCF->pTtlKeyCF->iTable,
                       pKey, nKey, &pOldTtl, &nOldTtl);
    if( pOldTtl && nOldTtl == 8 ){
      unsigned char *pExpKey = (unsigned char*)sqlite3Malloc(8 + nKey);
      if( pExpKey ){
        memcpy(pExpKey, pOldTtl, 8);
        memcpy(pExpKey + 8, pKey, nKey);
        kvstoreRawBtreeDelete(pKV, pCF->pTtlExpiryCF->iTable, pExpKey, 8 + nKey);
        sqlite3_free(pExpKey);
      }
    }
    int hadOldTtl = (pOldTtl != NULL && nOldTtl == 8);
    if( pOldTtl ) sqlite3_free(pOldTtl);
    kvstoreRawBtreeDelete(pKV, pCF->pTtlKeyCF->iTable, pKey, nKey);

    /* Update active TTL count: new entry → increment; clear TTL → decrement. */
    if( expire_ms > 0 && !hadOldTtl ){
      pCF->nTtlActive++;
    } else if( expire_ms == 0 && hadOldTtl ){
      if( pCF->nTtlActive > 0 ) pCF->nTtlActive--;
    }

    if( expire_ms > 0 ){
      /* Write new key CF entry. */
      unsigned char ttlBuf[8];
      kvstoreEncodeBE64(ttlBuf, expire_ms);
      rc = kvstoreRawBtreePutPlain(pKV, pCF->pTtlKeyCF->iTable, pKey, nKey, ttlBuf, 8);
      if( rc == SQLITE_OK ){
        /* Write new expiry CF entry: key=[8-byte expireMs][user_key], value=empty. */
        int nExpKey = 8 + nKey;
        unsigned char *pExpKey = (unsigned char*)sqlite3Malloc(nExpKey);
        if( !pExpKey ){
          rc = KVSTORE_NOMEM;
        } else {
          memcpy(pExpKey, ttlBuf, 8);
          memcpy(pExpKey + 8, pKey, nKey);
          rc = kvstoreRawBtreePutPlain(pKV, pCF->pTtlExpiryCF->iTable,
                                  pExpKey, nExpKey, NULL, 0);
          sqlite3_free(pExpKey);
        }
      }
    }
    /* expire_ms == 0: TTL entries already cleared above — nothing more needed. */
  }

  if( autoTrans ){
    if( rc == SQLITE_OK ){
      rc = kvstoreBtreeCommit(pKV); pKV->inTrans = 0;
      if( rc == SQLITE_OK ){
        kvstoreAutoCheckpoint(pKV);
        if( sqlite3BtreeBeginTrans(pKV->pBt, 0, 0) == SQLITE_OK ) pKV->inTrans = 1;
      }
    } else {
      kvstoreBtreeRollback(pKV); pKV->inTrans = 0;
      if( sqlite3BtreeBeginTrans(pKV->pBt, 0, 0) == SQLITE_OK ) pKV->inTrans = 1;
    }
  }

  KV_LEAVE(pKV);
  return rc;
}

int kvstore_put_ttl(
  KVStore *pKV,
  const void *pKey, int nKey,
  const void *pValue, int nValue,
  int64_t expire_ms
){
  if( !pKV || !pKV->pDefaultCF ) return KVSTORE_ERROR;
  return kvstore_cf_put_ttl(pKV->pDefaultCF, pKey, nKey, pValue, nValue, expire_ms);
}

/*
** kvstoreCfGetTtl — shared body of kvstore_cf_get_ttl and
** kvstore_cf_ttl_remaining.
**
** ppValue/pnValue non-NULL: read the value (caller must snkv_free it).
** ppValue/pnValue NULL:     only check that the key exists; the value is
**                           never read or decrypted, so the cost does not
**                           depend on the value size.
** TTL handling (lazy expiry, *pnRemaining) is identical in both modes.
*/
static int kvstoreCfGetTtl(
  KVColumnFamily *pCF,
  const void *pKey, int nKey,
  void **ppValue, int *pnValue,
  int64_t *pnRemaining
){
  int rc;
  if( ppValue ){ *ppValue = NULL; *pnValue = 0; }
  if( pnRemaining ) *pnRemaining = KVSTORE_NO_TTL;
  KVStore *pKV = pCF->pKV;

  KV_ENTER(pKV);

  if( pKV->closing ){
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }
  if( pKV->isCorrupted ){
    kvstoreSetError(pKV, "cannot get_ttl: database is corrupted");
    KV_LEAVE(pKV);
    return KVSTORE_CORRUPT;
  }
  if( !pKey || nKey <= 0 ){
    kvstoreSetError(pKV, "invalid key");
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }

  if( !pKV->inTrans ){
    rc = sqlite3BtreeBeginTrans(pKV->pBt, 0, 0);
    if( rc != SQLITE_OK ){
      KV_LEAVE(pKV);
      return rc;
    }
    pKV->inTrans = 1;
  }

  /* Step 1: check TTL key CF (if hasTtl). */
  int64_t remaining = KVSTORE_NO_TTL;
  if( pCF->hasTtl && pCF->pTtlKeyCF ){
    void *pTtlVal = NULL; int nTtlVal = 0;
    if( kvstoreRawBtreeGetPlain(pKV, pCF->pTtlKeyCF->iTable,
                            pKey, nKey, &pTtlVal, &nTtlVal) == SQLITE_OK
        && nTtlVal == 8 ){
      int64_t expireMs = kvstoreDecodeBE64((const unsigned char*)pTtlVal);
      sqlite3_free(pTtlVal);
      int64_t nowMs = kvstore_now_ms();
      if( nowMs >= expireMs ){
        /* Expired: lazy-delete from data CF, key CF, and expiry CF. */
        if( pCF->pReadCur ){ kvstoreFreeCursor(pCF->pReadCur); pCF->pReadCur = NULL; }
        if( pnRemaining ) *pnRemaining = 0;
        if( pKV->inTrans == 2 ){
          /* Caller owns this write transaction — defer reclamation, see
          ** kvstore_cf_get_internal for the same guard and rationale. */
        }else{
          if( pKV->inTrans == 1 ){
            kvstoreInvalidateReadCursors(pKV);
            kvstoreBtreeCommit(pKV); pKV->inTrans = 0;
          }
          if( sqlite3BtreeBeginTrans(pKV->pBt, 1, 0) == SQLITE_OK ){
            pKV->inTrans = 2;
            kvstoreRawBtreeDelete(pKV, pCF->iTable, pKey, nKey);
            kvstoreRawBtreeDelete(pKV, pCF->pTtlKeyCF->iTable, pKey, nKey);
            unsigned char expBuf[8]; kvstoreEncodeBE64(expBuf, expireMs);
            unsigned char *pExpKey = (unsigned char*)sqlite3Malloc(8 + nKey);
            if( pExpKey ){
              memcpy(pExpKey, expBuf, 8);
              memcpy(pExpKey + 8, pKey, nKey);
              kvstoreRawBtreeDelete(pKV, pCF->pTtlExpiryCF->iTable, pExpKey, 8 + nKey);
              sqlite3_free(pExpKey);
            }
            /* Count the key as gone only once the delete is committed; a
            ** failed commit marks the count stale instead. */
            if( kvstoreBtreeCommit(pKV) == SQLITE_OK ){
              pKV->stats.nTtlExpired++;
              if( pCF->nTtlActive > 0 ) pCF->nTtlActive--;
            }
            pKV->inTrans = 0;
            kvstoreAutoCheckpoint(pKV);
            if( sqlite3BtreeBeginTrans(pKV->pBt, 0, 0) == SQLITE_OK ) pKV->inTrans = 1;
          }
        }
        KV_LEAVE(pKV);
        return KVSTORE_NOTFOUND;
      }
      remaining = expireMs - nowMs;
    } else {
      if( pTtlVal ) sqlite3_free(pTtlVal);
    }
  }

  /* Step 2: read the value from the data CF — or, when the caller does not
  ** want it, only check that the key exists. */
  if( ppValue ){
    void *pValue = NULL; int nValue = 0;
    rc = kvstoreRawBtreeGet(pKV, pCF->iTable, pKey, nKey, &pValue, &nValue);
    if( rc != SQLITE_OK ){
      KV_LEAVE(pKV);
      return rc;
    }
    pKV->stats.nBytesRead += (u64)nValue;
    *ppValue = pValue; *pnValue = nValue;
  }else{
    int found = 0;
    rc = kvstoreRawBtreeExists(pKV, pCF->iTable, pKey, nKey, &found);
    if( rc == SQLITE_OK && !found ) rc = KVSTORE_NOTFOUND;
    if( rc != SQLITE_OK ){
      KV_LEAVE(pKV);
      return rc;
    }
  }
  pKV->stats.nGets++;
  if( pnRemaining ) *pnRemaining = remaining;

  KV_LEAVE(pKV);
  return KVSTORE_OK;
}

/*
** kvstore_cf_get_ttl — retrieve value with lazy TTL expiry for CF pCF.
** If expired: deletes key+TTL entries, returns KVSTORE_NOTFOUND, *pnRemaining=0.
** If valid:   *ppValue/ *pnValue set; caller must snkv_free(*ppValue).
**             *pnRemaining = remaining ms, or KVSTORE_NO_TTL if no TTL.
** pnRemaining may be NULL.
*/
int kvstore_cf_get_ttl(
  KVColumnFamily *pCF,
  const void *pKey, int nKey,
  void **ppValue, int *pnValue,
  int64_t *pnRemaining
){
  if( !pCF || !pCF->pKV || !ppValue || !pnValue ) return KVSTORE_ERROR;
  return kvstoreCfGetTtl(pCF, pKey, nKey, ppValue, pnValue, pnRemaining);
}

int kvstore_get_ttl(
  KVStore *pKV,
  const void *pKey, int nKey,
  void **ppValue, int *pnValue,
  int64_t *pnRemaining
){
  if( !pKV || !pKV->pDefaultCF ) return KVSTORE_ERROR;
  return kvstore_cf_get_ttl(pKV->pDefaultCF, pKey, nKey, ppValue, pnValue, pnRemaining);
}

/*
** kvstore_cf_ttl_remaining — return remaining TTL in ms for key in CF pCF.
**   KVSTORE_NO_TTL (-1) — key exists, no expiry.
**   0                   — key just expired (lazy delete performed).
**   N > 0               — N ms remain.
** Returns KVSTORE_NOTFOUND if the key does not exist.
*/
int kvstore_cf_ttl_remaining(
  KVColumnFamily *pCF,
  const void *pKey, int nKey,
  int64_t *pnRemaining
){
  if( !pnRemaining ) return KVSTORE_ERROR;
  *pnRemaining = KVSTORE_NO_TTL;
  if( !pCF || !pCF->pKV ) return KVSTORE_ERROR;
  /* Existence + TTL only: the value is never read. */
  int rc = kvstoreCfGetTtl(pCF, pKey, nKey, NULL, NULL, pnRemaining);
  /* "just expired": get_ttl sets *pnRemaining=0 then returns NOTFOUND.
  ** "truly absent":  *pnRemaining stays KVSTORE_NO_TTL, also returns NOTFOUND.
  ** Return OK with remaining=0 so callers can distinguish the two cases. */
  if( rc == KVSTORE_NOTFOUND && *pnRemaining == 0 ){
    return KVSTORE_OK;
  }
  return rc;
}

int kvstore_ttl_remaining(
  KVStore *pKV,
  const void *pKey, int nKey,
  int64_t *pnRemaining
){
  if( !pKV || !pKV->pDefaultCF ) return KVSTORE_ERROR;
  return kvstore_cf_ttl_remaining(pKV->pDefaultCF, pKey, nKey, pnRemaining);
}

/*
** kvstore_cf_purge_expired — scan the expiry index CF and delete all
** expired entries.  Uses the 8-byte BE expire_ms prefix sort order to
** stop at the first unexpired entry — O(expired keys), not O(all TTL keys).
** *pnDeleted (may be NULL) — set to number of data keys deleted.
*/
/*
** Maximum number of keys to scan and delete per purge batch.
** The mutex is released between batches, allowing other operations to run.
*/
#ifndef KVSTORE_PURGE_BATCH
# define KVSTORE_PURGE_BATCH 256
#endif

int kvstore_cf_purge_expired(KVColumnFamily *pCF, int *pnDeleted){
  int nDeleted = 0;

  if( !pCF || !pCF->pKV ) return KVSTORE_ERROR;
  if( pnDeleted ) *pnDeleted = 0;
  KVStore *pKV = pCF->pKV;

  for(;;){
    int   nExpired = 0;       /* expired entries deleted in this batch */
    int   nBatchDel = 0;      /* data rows deleted in this batch */
    int   rc = SQLITE_OK;

    KV_ENTER(pKV);

    if( pKV->closing || !pCF->hasTtl || !pCF->pTtlExpiryCF ){
      KV_LEAVE(pKV);
      break;
    }
    if( pKV->isCorrupted ){
      kvstoreSetError(pKV, "cannot purge_expired: database is corrupted");
      KV_LEAVE(pKV);
      return KVSTORE_CORRUPT;
    }

    /* Upgrade to a write transaction so the scan and delete are atomic
    ** per batch.  Opening a read cursor inside a write transaction is safe.
    ** If the caller already owns a write transaction (kvstore_begin), work
    ** inside it: committing or rolling back here would end the caller's
    ** transaction behind their back. */
    int callerTrans = (pKV->inTrans == 2);
    if( !callerTrans ){
      if( pKV->inTrans == 1 ){
        kvstoreInvalidateReadCursors(pKV);
        kvstoreBtreeCommit(pKV); pKV->inTrans = 0;
      }
      rc = sqlite3BtreeBeginTrans(pKV->pBt, 1, 0);
      if( rc != SQLITE_OK ){
        kvstoreRestorePersistentRead(pKV);
        KV_LEAVE(pKV);
        return rc;
      }
      pKV->inTrans = 2;
    }

    int64_t nowMs = kvstore_now_ms();

    /* Delete expired entries one at a time, at most KVSTORE_PURGE_BATCH per
    ** transaction.  The expiry CF is sorted by its 8-byte BE expire_ms
    ** prefix, so the next expired entry is always the first one: copy its
    ** key into one reusable buffer, close the cursor, delete its three rows,
    ** repeat; stop at the first unexpired entry.  Memory is one cursor and
    ** one key whatever the batch size (no per-batch key arrays: up to
    ** 256 x 64 KB keys before, plus ~3 KB of stack). */
    {
      BtCursor *pCur = kvstoreAllocCursor();
      unsigned char *pExpKey = NULL; int nExpKeyAlloc = 0;
      if( !pCur ) rc = SQLITE_NOMEM;
      if( pCF->pReadCur ){ kvstoreFreeCursor(pCF->pReadCur); pCF->pReadCur = NULL; }
      while( rc == SQLITE_OK && nExpired < KVSTORE_PURGE_BATCH ){
        int res = 0, stop = 0, storedKeyLen = 0;
        rc = sqlite3BtreeCursor(pKV->pBt, pCF->pTtlExpiryCF->iTable,
                                0, pKV->pKeyInfo, pCur);
        if( rc == SQLITE_OK ) rc = sqlite3BtreeFirst(pCur, &res);
        if( rc == SQLITE_OK && res ) stop = 1;          /* nothing left */
        if( rc == SQLITE_OK && !stop ){
          u32 payloadSz = kvstorePayloadSize(pCur);
          unsigned char hdr[4];
          if( payloadSz < 4 + 8 ) rc = KVSTORE_CORRUPT;
          if( rc == SQLITE_OK ) rc = sqlite3BtreePayload(pCur, 0, 4, hdr);
          if( rc == SQLITE_OK ){
            storedKeyLen = kvstoreGetLen(hdr);
            if( storedKeyLen < 8 || 4 + (i64)storedKeyLen > (i64)payloadSz ){
              rc = KVSTORE_CORRUPT;
            }
          }
          if( rc == SQLITE_OK ){
            unsigned char timeBuf[8];
            rc = sqlite3BtreePayload(pCur, 4, 8, timeBuf);
            if( rc == SQLITE_OK && nowMs < kvstoreDecodeBE64(timeBuf) ) stop = 1;
          }
          if( rc == SQLITE_OK && !stop ){
            rc = kvstoreGrowBuf(&pExpKey, &nExpKeyAlloc, storedKeyLen);
            if( rc == SQLITE_OK ){
              rc = sqlite3BtreePayload(pCur, 4, (u32)storedKeyLen, pExpKey);
            }
          }
        }
        sqlite3BtreeCloseCursor(pCur);                  /* close before deleting */
        sqlite3BtreeCursorZero(pCur);
        if( rc != SQLITE_OK || stop ) break;

        int nUserKey         = storedKeyLen - 8;
        const void *pUserKey = pExpKey + 8;
        /* A missing data or key-index row is tolerated (already gone); any
        ** other error aborts the batch so it is rolled back as a whole. */
        rc = kvstoreRawBtreeDelete(pKV, pCF->iTable, pUserKey, nUserKey);
        if( rc == SQLITE_OK ) nBatchDel++;
        else if( rc == KVSTORE_NOTFOUND ) rc = SQLITE_OK;
        if( rc != SQLITE_OK ) break;
        rc = kvstoreRawBtreeDelete(pKV, pCF->pTtlKeyCF->iTable, pUserKey, nUserKey);
        if( rc == KVSTORE_NOTFOUND ) rc = SQLITE_OK;
        if( rc != SQLITE_OK ) break;
        /* The expiry row must go, or the next round finds it again. */
        rc = kvstoreRawBtreeDelete(pKV, pCF->pTtlExpiryCF->iTable,
                                   pExpKey, storedKeyLen);
        if( rc == KVSTORE_NOTFOUND ) rc = KVSTORE_CORRUPT;
        if( rc == SQLITE_OK ) nExpired++;
      }
      if( pExpKey ) sqlite3_free(pExpKey);
      kvstoreFreeCursor(pCur);
    }

    /* Commit or rollback this batch (the caller's transaction is left for
    ** the caller to commit or roll back). */
    if( callerTrans ){
      /* nothing: the deletes are part of the caller's transaction */
    }else if( rc == SQLITE_OK ){
      rc = kvstoreBtreeCommit(pKV); pKV->inTrans = 0;
      if( rc == SQLITE_OK ){
        kvstoreAutoCheckpoint(pKV);
        if( sqlite3BtreeBeginTrans(pKV->pBt, 0, 0) == SQLITE_OK ) pKV->inTrans = 1;
      }
    } else {
      kvstoreBtreeRollback(pKV); pKV->inTrans = 0;
      if( sqlite3BtreeBeginTrans(pKV->pBt, 0, 0) == SQLITE_OK ) pKV->inTrans = 1;
    }

    /* Count the batch only once its deletes stand: a rolled-back batch
    ** deleted nothing. */
    if( callerTrans || rc == SQLITE_OK ){
      nDeleted += nBatchDel;
      pKV->stats.nTtlPurged += nBatchDel;
      pCF->nTtlActive = pCF->nTtlActive > nBatchDel ? pCF->nTtlActive - nBatchDel : 0;
    }

    KV_LEAVE(pKV);

    if( rc != SQLITE_OK ){
      if( pnDeleted ) *pnDeleted = nDeleted;     /* committed before the error */
      return rc;
    }
    /* If we found fewer than a full batch, there are no more expired keys. */
    if( nExpired < KVSTORE_PURGE_BATCH ) break;
  }

  if( pnDeleted ) *pnDeleted = nDeleted;
  return KVSTORE_OK;
}

int kvstore_purge_expired(KVStore *pKV, int *pnDeleted){
  if( !pKV || !pKV->pDefaultCF ) return KVSTORE_ERROR;
  return kvstore_cf_purge_expired(pKV->pDefaultCF, pnDeleted);
}

/* ========== PUT-IF-ABSENT ========== */

/*
** kvstore_cf_put_if_absent — insert key/value only if the key does not
** already exist (accounting for lazy TTL expiry).
**
**   expire_ms > 0  — absolute expiry in ms; key is also absent if already
**                    present but expired (lazy delete performed)
**   expire_ms == 0 — no TTL for the new entry
**   pInserted      — set to 1 if inserted, 0 if key already existed; may be NULL
**
** The check and insert are performed atomically inside one write transaction.
** If the caller is already in a write transaction (inTrans == 2) the existing
** transaction is used and autoTrans is not started.
*/
int kvstore_cf_put_if_absent(
  KVColumnFamily *pCF,
  const void *pKey, int nKey,
  const void *pValue, int nValue,
  int64_t expire_ms,
  int *pInserted
){
  int rc = KVSTORE_OK;
  int autoTrans = 0;
  int inserted = 0;
  if( pInserted ) *pInserted = 0;
  if( !pCF || !pCF->pKV ) return KVSTORE_ERROR;
  KVStore *pKV = pCF->pKV;

  KV_ENTER(pKV);

  if( pKV->closing ){
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }
  if( pKV->isCorrupted ){
    kvstoreSetError(pKV, "cannot put_if_absent: database is corrupted");
    KV_LEAVE(pKV);
    return KVSTORE_CORRUPT;
  }
  rc = kvstoreValidateKeyValue(pKV, pKey, nKey, pValue, nValue);
  if( rc != KVSTORE_OK ){
    KV_LEAVE(pKV);
    return rc;
  }

  /* Upgrade to a write transaction (autoTrans pattern). */
  if( pKV->inTrans != 2 ){
    if( pKV->inTrans == 1 ){
      kvstoreInvalidateReadCursors(pKV);
      kvstoreBtreeCommit(pKV); pKV->inTrans = 0;
    }
    rc = sqlite3BtreeBeginTrans(pKV->pBt, 1, 0);
    if( rc != SQLITE_OK ){
      kvstoreRestorePersistentRead(pKV);
      KV_LEAVE(pKV);
      return rc;
    }
    autoTrans = 1;
    pKV->inTrans = 2;
  }

  /* Lazily create TTL index CFs when expire_ms > 0, or open them when
  ** they already exist on disk (pCF->hasTtl == 1 after a prior put_ttl).
  ** We need them open to correctly detect expired keys. */
  if( expire_ms > 0 || pCF->hasTtl ){
    rc = kvstoreGetOrCreateTtlCFs(pCF);
    if( rc != KVSTORE_OK ) goto pia_done;
  }

  /* ---- Check whether the key already exists in the data CF ----
  ** Seek only: the existing value is not needed, so do not read (or, on
  ** encrypted stores, decrypt) it. */
  {
    int keyFound = 0;
    rc = kvstoreRawBtreeExists(pKV, pCF->iTable, pKey, nKey, &keyFound);
    if( rc != SQLITE_OK ) goto pia_done;

    if( keyFound && pCF->hasTtl && pCF->pTtlKeyCF ){
      /* Check for expiry: read the 8-byte expiry timestamp from key CF. */
      void *pTtlBuf = NULL; int nTtlBuf = 0;
      int ttlRc = kvstoreRawBtreeGetPlain(pKV, pCF->pTtlKeyCF->iTable,
                                     pKey, nKey, &pTtlBuf, &nTtlBuf);
      if( ttlRc == SQLITE_OK && pTtlBuf && nTtlBuf == 8 ){
        int64_t expireAt = kvstoreDecodeBE64((const unsigned char*)pTtlBuf);
        sqlite3_free(pTtlBuf);
        if( expireAt <= kvstore_now_ms() ){
          /* Expired — lazy delete: data, expiry-index, key-index entries. */
          kvstoreRawBtreeDelete(pKV, pCF->iTable, pKey, nKey);
          {
            unsigned char expBuf[8];
            kvstoreEncodeBE64(expBuf, expireAt);
            unsigned char *pExpKey = (unsigned char*)sqlite3Malloc(8 + nKey);
            if( pExpKey ){
              memcpy(pExpKey, expBuf, 8);
              memcpy(pExpKey + 8, pKey, nKey);
              kvstoreRawBtreeDelete(pKV, pCF->pTtlExpiryCF->iTable,
                                    pExpKey, 8 + nKey);
              sqlite3_free(pExpKey);
            }
          }
          kvstoreRawBtreeDelete(pKV, pCF->pTtlKeyCF->iTable, pKey, nKey);
          if( pCF->nTtlActive > 0 ) pCF->nTtlActive--;
          pKV->stats.nTtlExpired++;
          keyFound = 0;  /* treat as absent */
        }
        /* else: TTL present but not yet expired — key is live */
      } else {
        /* No TTL entry → permanent key (or failed read — treat as live). */
        if( pTtlBuf ) sqlite3_free(pTtlBuf);
        /* keyFound remains 1 */
      }
    }

    if( keyFound ){
      /* Key exists and is live — do not insert. */
      rc = KVSTORE_OK;
      goto pia_done;
    }
  }

  /* ---- Key is absent — write data + optional TTL ---- */
  rc = kvstoreRawBtreePut(pKV, pCF->iTable, pKey, nKey, pValue, nValue);
  if( rc == SQLITE_OK ){
    pKV->stats.nPuts++;
    pKV->stats.nBytesWritten += (u64)nKey + (u64)nValue;

    if( expire_ms > 0 ){
      unsigned char ttlBuf[8];
      kvstoreEncodeBE64(ttlBuf, expire_ms);
      rc = kvstoreRawBtreePutPlain(pKV, pCF->pTtlKeyCF->iTable,
                              pKey, nKey, ttlBuf, 8);
      if( rc == SQLITE_OK ){
        int nExpKey = 8 + nKey;
        unsigned char *pExpKey = (unsigned char*)sqlite3Malloc(nExpKey);
        if( !pExpKey ){
          rc = KVSTORE_NOMEM;
        } else {
          memcpy(pExpKey, ttlBuf, 8);
          memcpy(pExpKey + 8, pKey, nKey);
          rc = kvstoreRawBtreePutPlain(pKV, pCF->pTtlExpiryCF->iTable,
                                  pExpKey, nExpKey, NULL, 0);
          sqlite3_free(pExpKey);
        }
      }
      if( rc == SQLITE_OK ) pCF->nTtlActive++;
    }

    if( rc == SQLITE_OK ) inserted = 1;
  }

pia_done:
  if( autoTrans ){
    if( rc == SQLITE_OK ){
      rc = kvstoreBtreeCommit(pKV); pKV->inTrans = 0;
      if( rc == SQLITE_OK ){
        kvstoreAutoCheckpoint(pKV);
        if( sqlite3BtreeBeginTrans(pKV->pBt, 0, 0) == SQLITE_OK ) pKV->inTrans = 1;
      }
    } else {
      kvstoreBtreeRollback(pKV); pKV->inTrans = 0;
      if( sqlite3BtreeBeginTrans(pKV->pBt, 0, 0) == SQLITE_OK ) pKV->inTrans = 1;
    }
  }

  if( pInserted ) *pInserted = inserted;
  KV_LEAVE(pKV);
  return (rc == SQLITE_OK) ? KVSTORE_OK : rc;
}

int kvstore_put_if_absent(
  KVStore *pKV,
  const void *pKey, int nKey,
  const void *pValue, int nValue,
  int64_t expire_ms,
  int *pInserted
){
  if( !pKV || !pKV->pDefaultCF ) return KVSTORE_ERROR;
  return kvstore_cf_put_if_absent(pKV->pDefaultCF, pKey, nKey,
                                  pValue, nValue, expire_ms, pInserted);
}

/* ========== BULK CLEAR ========== */

/*
** kvstore_cf_clear — remove every key-value pair from column family pCF.
** Also clears the associated TTL index CFs when present.
**
** PRECONDITION: No open iterators on pCF (or its TTL sub-CFs) may exist
** when this function is called.  sqlite3BtreeClearTable invalidates all
** cursors pointing at the cleared table; reading through a stale cursor
** is undefined behaviour.
**
** The clear is performed as a single atomic write transaction.  If the
** caller already holds a write transaction (inTrans == 2) the existing
** transaction is used.
*/
int kvstore_cf_clear(KVColumnFamily *pCF){
  int rc = KVSTORE_OK;
  int autoTrans = 0;
  if( !pCF || !pCF->pKV ) return KVSTORE_ERROR;
  KVStore *pKV = pCF->pKV;

  KV_ENTER(pKV);

  if( pKV->closing ){
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }
  if( pKV->isCorrupted ){
    kvstoreSetError(pKV, "cannot clear: database is corrupted");
    KV_LEAVE(pKV);
    return KVSTORE_CORRUPT;
  }

  /* Upgrade to a write transaction. */
  if( pKV->inTrans != 2 ){
    if( pKV->inTrans == 1 ){
      kvstoreInvalidateReadCursors(pKV);
      kvstoreBtreeCommit(pKV); pKV->inTrans = 0;
    }
    rc = sqlite3BtreeBeginTrans(pKV->pBt, 1, 0);
    if( rc != SQLITE_OK ){
      kvstoreRestorePersistentRead(pKV);
      KV_LEAVE(pKV);
      return rc;
    }
    autoTrans = 1;
    pKV->inTrans = 2;
  }

  /* Clear the main data table. */
  rc = sqlite3BtreeClearTable(pKV->pBt, pCF->iTable, NULL);
  if( rc != SQLITE_OK ) goto clear_done;

  /* Clear TTL index CFs — three cases:
  **
  **   Case A: hasTtl == 1 and pTtlKeyCF != NULL
  **           TTL CFs are fully open in this session; clear directly.
  **
  **   Case B: hasTtl == 1 but pTtlKeyCF == NULL
  **           This CF had TTL in a previous session.  We must open them
  **           before we can clear them (kvstoreGetOrCreateTtlCFs uses
  **           CREATE-OR-OPEN semantics so it is safe to call here).
  **
  **   Case C: hasTtl == 0
  **           TTL CFs were never created for this CF; nothing to clear.
  */
  if( pCF->hasTtl ){
    /* Case A or B: ensure TTL CFs are open. */
    rc = kvstoreGetOrCreateTtlCFs(pCF);
    if( rc != KVSTORE_OK ) goto clear_done;

    rc = sqlite3BtreeClearTable(pKV->pBt, pCF->pTtlKeyCF->iTable, NULL);
    if( rc != SQLITE_OK ) goto clear_done;
    rc = sqlite3BtreeClearTable(pKV->pBt, pCF->pTtlExpiryCF->iTable, NULL);
    if( rc != SQLITE_OK ) goto clear_done;
    pCF->nTtlActive = 0;
  }

clear_done:
  if( autoTrans ){
    if( rc == SQLITE_OK ){
      rc = kvstoreBtreeCommit(pKV); pKV->inTrans = 0;
      if( rc == SQLITE_OK ){
        kvstoreAutoCheckpoint(pKV);
        if( sqlite3BtreeBeginTrans(pKV->pBt, 0, 0) == SQLITE_OK ) pKV->inTrans = 1;
      }
    } else {
      kvstoreBtreeRollback(pKV); pKV->inTrans = 0;
      if( sqlite3BtreeBeginTrans(pKV->pBt, 0, 0) == SQLITE_OK ) pKV->inTrans = 1;
    }
  }

  KV_LEAVE(pKV);
  return (rc == SQLITE_OK) ? KVSTORE_OK : rc;
}

int kvstore_clear(KVStore *pKV){
  if( !pKV || !pKV->pDefaultCF ) return KVSTORE_ERROR;
  return kvstore_cf_clear(pKV->pDefaultCF);
}

/* ===== SNKV compatibility functions ===== */

int sqlite3CorruptError(int lineno){
  sqlite3_log(SQLITE_CORRUPT,
    "database corruption at line %d of [%.10s]",
    lineno, SQLITE_SOURCE_ID);
  return SQLITE_CORRUPT;
}

int sqlite3CantopenError(int lineno){
  sqlite3_log(SQLITE_CANTOPEN,
    "cannot open file at line %d of [%.10s]",
    lineno, SQLITE_SOURCE_ID);
  return SQLITE_CANTOPEN;
}

int sqlite3MisuseError(int lineno){
  sqlite3_log(SQLITE_MISUSE,
    "misuse at line %d of [%.10s]",
    lineno, SQLITE_SOURCE_ID);
  return SQLITE_MISUSE;
}

#if defined(SQLITE_DEBUG) || defined(SQLITE_ENABLE_CORRUPT_PGNO)
int sqlite3CorruptPgnoError(int lineno, Pgno pgno){
  sqlite3_log(SQLITE_CORRUPT,
    "database corruption page %u at line %d of [%.10s]",
    pgno, lineno, SQLITE_SOURCE_ID);
  return SQLITE_CORRUPT;
}
#endif

#ifdef SQLITE_DEBUG
int sqlite3NomemError(int lineno){
  return SQLITE_NOMEM;
}
int sqlite3IoerrnomemError(int lineno){
  return SQLITE_IOERR_NOMEM;
}
#endif

/*
** Minimal sqlite3_initialize – sets up mutexes, memory allocator,
** page cache, and OS (VFS).  Skips SQL-layer registration.
*/
int sqlite3_initialize(void){
  int rc;

  if( sqlite3GlobalConfig.isInit ){
    return SQLITE_OK;
  }
  if( sqlite3GlobalConfig.inProgress ){
    return SQLITE_OK;
  }
  sqlite3GlobalConfig.inProgress = 1;

  rc = sqlite3MutexInit();
  if( rc ) goto done;

  sqlite3GlobalConfig.isMutexInit = 1;
  if( !sqlite3GlobalConfig.isMallocInit ){
    rc = sqlite3MallocInit();
    if( rc ) goto done;
    sqlite3GlobalConfig.isMallocInit = 1;
  }

  if( !sqlite3GlobalConfig.isPCacheInit ){
    rc = sqlite3PcacheInitialize();
    if( rc ) goto done;
    sqlite3GlobalConfig.isPCacheInit = 1;
  }

  rc = sqlite3OsInit();
  if( rc ) goto done;

  sqlite3PCacheBufferSetup(
    sqlite3GlobalConfig.pPage,
    sqlite3GlobalConfig.szPage,
    sqlite3GlobalConfig.nPage
  );

  sqlite3MemoryBarrier();
  sqlite3GlobalConfig.isInit = 1;

done:
  sqlite3GlobalConfig.inProgress = 0;
  return rc;
}

/*
** Minimal sqlite3_config – only handle the most common options.
*/
int sqlite3_config(int op, ...){
  int rc = SQLITE_OK;
  if( sqlite3GlobalConfig.isInit ) return SQLITE_MISUSE_BKPT;

  va_list ap;
  va_start(ap, op);
  switch( op ){
    case SQLITE_CONFIG_SINGLETHREAD:
      sqlite3GlobalConfig.bCoreMutex = 0;
      sqlite3GlobalConfig.bFullMutex = 0;
      break;
    case SQLITE_CONFIG_MULTITHREAD:
      sqlite3GlobalConfig.bCoreMutex = 1;
      sqlite3GlobalConfig.bFullMutex = 0;
      break;
    case SQLITE_CONFIG_SERIALIZED:
      sqlite3GlobalConfig.bCoreMutex = 1;
      sqlite3GlobalConfig.bFullMutex = 1;
      break;
    case SQLITE_CONFIG_MEMSTATUS:
      sqlite3GlobalConfig.bMemstat = va_arg(ap, int);
      break;
    case SQLITE_CONFIG_SMALL_MALLOC:
      sqlite3GlobalConfig.bSmallMalloc = va_arg(ap, int);
      break;
    case SQLITE_CONFIG_MALLOC: {
      sqlite3_mem_methods *p = va_arg(ap, sqlite3_mem_methods*);
      if( p ) sqlite3GlobalConfig.m = *p;
      break;
    }
    case SQLITE_CONFIG_GETMALLOC: {
      sqlite3_mem_methods *p = va_arg(ap, sqlite3_mem_methods*);
      if( p ) *p = sqlite3GlobalConfig.m;
      break;
    }
    case SQLITE_CONFIG_MUTEX: {
      sqlite3_mutex_methods *p = va_arg(ap, sqlite3_mutex_methods*);
      if( p ) sqlite3GlobalConfig.mutex = *p;
      break;
    }
    case SQLITE_CONFIG_GETMUTEX: {
      sqlite3_mutex_methods *p = va_arg(ap, sqlite3_mutex_methods*);
      if( p ) *p = sqlite3GlobalConfig.mutex;
      break;
    }
    case SQLITE_CONFIG_PCACHE2: {
      sqlite3_pcache_methods2 *p = va_arg(ap, sqlite3_pcache_methods2*);
      if( p ) sqlite3GlobalConfig.pcache2 = *p;
      break;
    }
    case SQLITE_CONFIG_GETPCACHE2: {
      sqlite3_pcache_methods2 *p = va_arg(ap, sqlite3_pcache_methods2*);
      if( p ) *p = sqlite3GlobalConfig.pcache2;
      break;
    }
    default:
      rc = SQLITE_OK;  /* Silently ignore unknown options */
      break;
  }
  va_end(ap);
  return rc;
}

/* ======================================================================
** Encryption public API
** ======================================================================
**
** kvstore_open_encrypted  — open/create an encrypted store
** kvstore_is_encrypted    — query encryption state
** kvstore_reencrypt       — change the password
** kvstore_remove_encryption — decrypt in-place and reopen as plaintext
*/

/* Helper: try to reopen the persistent read transaction.
** Called whenever a write-begin fails after the persistent read was released,
** so subsequent reads don't pay per-call BeginTrans/Commit overhead. */
static void kvstoreRestorePersistentRead(KVStore *pKV){
  if( pKV->inTrans == 0 ){
    if( sqlite3BtreeBeginTrans(pKV->pBt, 0, 0) == SQLITE_OK ){
      pKV->inTrans = 1;
    }
  }
}

/* Helper: ensure we are in a write transaction.  Returns KVSTORE_OK on
** success or an error code.  Sets *pAutoTrans to 1 if we started one. */
static int kvstoreEnsureWrite(KVStore *pKV, int *pAutoTrans){
  *pAutoTrans = 0;
  if( pKV->inTrans == 2 ) return KVSTORE_OK;
  if( pKV->inTrans == 1 ){
    kvstoreInvalidateReadCursors(pKV);
    kvstoreBtreeCommit(pKV);
    pKV->inTrans = 0;
  }
  int rc = sqlite3BtreeBeginTrans(pKV->pBt, 1, 0);
  if( rc != SQLITE_OK ){
    kvstoreRestorePersistentRead(pKV);
    return rc;
  }
  pKV->inTrans = 2;
  *pAutoTrans = 1;
  return KVSTORE_OK;
}

/* Helper: commit or roll back an auto-transaction started by kvstoreEnsureWrite.
** Returns rc, or the commit's error if rc was OK but the commit failed. */
static int kvstoreFinishWrite(KVStore *pKV, int autoTrans, int rc){
  if( !autoTrans ) return rc;
  if( rc == KVSTORE_OK ){
    rc = kvstoreBtreeCommit(pKV);
    pKV->inTrans = 0;
    if( rc == SQLITE_OK ) kvstoreAutoCheckpoint(pKV);
    if( sqlite3BtreeBeginTrans(pKV->pBt, 0, 0) == SQLITE_OK )
      pKV->inTrans = 1;
  } else {
    kvstoreBtreeRollback(pKV);
    pKV->inTrans = 0;
    if( sqlite3BtreeBeginTrans(pKV->pBt, 0, 0) == SQLITE_OK )
      pKV->inTrans = 1;
  }
  return rc;
}

/*
** Write or verify the __snkv_auth__ CF when opening an encrypted store.
**
** isNew == 1: generate salt, derive key, write salt+params+verify tag.
** isNew == 0: read salt+params, derive key, verify the verify tag.
**
** On success pKV->aEncKey and pKV->bEncrypted are set.
** Returns KVSTORE_OK, KVSTORE_AUTH_FAILED, or KVSTORE_ERROR.
*/
static int kvstoreEncSetupAuth(
  KVStore *pKV,
  const void *pPassword, int nPassword,
  int isNew
){
  int rc;
  int autoTrans = 0;

  KV_ENTER(pKV);

  rc = kvstoreEnsureWrite(pKV, &autoTrans);
  if( rc != KVSTORE_OK ){
    KV_LEAVE(pKV);
    return rc;
  }

  /* Open or create the __snkv_auth__ column family */
  KVColumnFamily *pAuthCF = NULL;
  rc = kvstoreCreateOrOpenHiddenCF(pKV, SNKV_AUTH_CF_NAME, &pAuthCF);
  if( rc != KVSTORE_OK ){
    kvstoreFinishWrite(pKV, autoTrans, rc);
    KV_LEAVE(pKV);
    return rc;
  }

  uint8_t aSalt[SNKV_ENC_SALT_LEN];
  uint32_t mCost = SNKV_ENC_M_COST;
  uint32_t tCost = SNKV_ENC_T_COST;

  if( isNew ){
    /* Generate fresh salt via SQLite's cross-platform PRNG (seeded from OS entropy).
    ** Salt only needs uniqueness per DB to prevent rainbow-table attacks —
    ** sqlite3_randomness() is sufficient and avoids platform-specific #ifdefs. */
    sqlite3_randomness(SNKV_ENC_SALT_LEN, aSalt);
    /* Store salt (plaintext) */
    rc = kvstoreRawBtreePut(pKV, pAuthCF->iTable,
                            SNKV_AUTH_KEY_SALT, (int)strlen(SNKV_AUTH_KEY_SALT),
                            aSalt, SNKV_ENC_SALT_LEN);
    /* Store params: [mCost(4 BE)][tCost(4 BE)] (plaintext) */
    unsigned char params[8];
    params[0]=(mCost>>24)&0xFF; params[1]=(mCost>>16)&0xFF;
    params[2]=(mCost>> 8)&0xFF; params[3]= mCost     &0xFF;
    params[4]=(tCost>>24)&0xFF; params[5]=(tCost>>16)&0xFF;
    params[6]=(tCost>> 8)&0xFF; params[7]= tCost     &0xFF;
    if( rc == KVSTORE_OK )
      rc = kvstoreRawBtreePut(pKV, pAuthCF->iTable,
                              SNKV_AUTH_KEY_PARAMS, (int)strlen(SNKV_AUTH_KEY_PARAMS),
                              params, 8);
    if( rc != KVSTORE_OK ){
      kvstoreFreeCFStruct(pAuthCF);
      kvstoreFinishWrite(pKV, autoTrans, rc);
      KV_LEAVE(pKV);
      return rc;
    }
  } else {
    /* Read existing salt */
    void *pSaltVal = NULL; int nSaltVal = 0;
    rc = kvstoreRawBtreeGet(pKV, pAuthCF->iTable,
                            SNKV_AUTH_KEY_SALT, (int)strlen(SNKV_AUTH_KEY_SALT),
                            &pSaltVal, &nSaltVal);
    if( rc != KVSTORE_OK || nSaltVal != SNKV_ENC_SALT_LEN ){
      if( pSaltVal ) sqlite3_free(pSaltVal);
      kvstoreFreeCFStruct(pAuthCF);
      kvstoreFinishWrite(pKV, autoTrans, KVSTORE_AUTH_FAILED);
      KV_LEAVE(pKV);
      return KVSTORE_AUTH_FAILED;
    }
    memcpy(aSalt, pSaltVal, SNKV_ENC_SALT_LEN);
    sqlite3_free(pSaltVal);

    /* Read params */
    void *pParamsVal = NULL; int nParamsVal = 0;
    rc = kvstoreRawBtreeGet(pKV, pAuthCF->iTable,
                            SNKV_AUTH_KEY_PARAMS, (int)strlen(SNKV_AUTH_KEY_PARAMS),
                            &pParamsVal, &nParamsVal);
    if( rc == KVSTORE_OK && nParamsVal == 8 ){
      unsigned char *p = (unsigned char *)pParamsVal;
      mCost = ((uint32_t)p[0]<<24)|((uint32_t)p[1]<<16)|
              ((uint32_t)p[2]<<8)|(uint32_t)p[3];
      tCost = ((uint32_t)p[4]<<24)|((uint32_t)p[5]<<16)|
              ((uint32_t)p[6]<<8)|(uint32_t)p[7];
    }
    if( pParamsVal ) sqlite3_free(pParamsVal);
  }

  /* Derive the encryption key */
  uint8_t aKey[SNKV_ENC_KEY_LEN];
  {
    int drc = kvstoreEncDeriveKey(aKey, pPassword, nPassword, aSalt, mCost, tCost);
    if( drc != KVSTORE_OK ){
      kvstoreFreeCFStruct(pAuthCF);
      kvstoreFinishWrite(pKV, autoTrans, drc);
      kvstoreSetError(pKV, drc == KVSTORE_CORRUPT
          ? "encryption parameters in the file are out of range"
          : "out of memory deriving the encryption key");
      KV_LEAVE(pKV);
      return drc;
    }
  }

  if( isNew ){
    /* Write the verify tag encrypted with the new key — must enable bEncrypted first */
    memcpy(pKV->aEncKey, aKey, SNKV_ENC_KEY_LEN);
    pKV->bEncrypted = 1;
    rc = kvstoreRawBtreePut(pKV, pAuthCF->iTable,
                            SNKV_AUTH_KEY_VERIFY, (int)strlen(SNKV_AUTH_KEY_VERIFY),
                            SNKV_AUTH_VERIFY, SNKV_AUTH_VERIFY_LEN);
    if( rc != KVSTORE_OK ){
      kvstoreEncWipe(pKV->aEncKey, SNKV_ENC_KEY_LEN);
      pKV->bEncrypted = 0;
    }
  } else {
    /* Temporarily enable encryption to decrypt the verify tag */
    memcpy(pKV->aEncKey, aKey, SNKV_ENC_KEY_LEN);
    pKV->bEncrypted = 1;
    void *pVerify = NULL; int nVerify = 0;
    int vrc = kvstoreRawBtreeGet(pKV, pAuthCF->iTable,
                                 SNKV_AUTH_KEY_VERIFY, (int)strlen(SNKV_AUTH_KEY_VERIFY),
                                 &pVerify, &nVerify);
    if( vrc != KVSTORE_OK
     || nVerify != SNKV_AUTH_VERIFY_LEN
     || memcmp(pVerify, SNKV_AUTH_VERIFY, SNKV_AUTH_VERIFY_LEN) != 0 )
    {
      if( pVerify ) sqlite3_free(pVerify);
      kvstoreEncWipe(pKV->aEncKey, SNKV_ENC_KEY_LEN);
      pKV->bEncrypted = 0;
      rc = KVSTORE_AUTH_FAILED;
    } else {
      if( pVerify ) sqlite3_free(pVerify);
      rc = KVSTORE_OK;
    }
  }

  kvstoreEncWipe(aKey, SNKV_ENC_KEY_LEN);
  kvstoreFreeCFStruct(pAuthCF);
  rc = kvstoreFinishWrite(pKV, autoTrans, rc);
  KV_LEAVE(pKV);
  return rc;
}

/* Forward declarations needed by kvstore_open_encrypted */
typedef int (*kvstoreCFIterFn)(KVStore*, int /*iTable*/, void* /*pArg*/);
static int kvstoreRewriteCFTable(KVStore*, int, const uint8_t*, const uint8_t*);
static int kvstoreForEachUserCF(KVStore *pKV, kvstoreCFIterFn fn, void *pArg, int bSkipPlain);
static int kvstoreEncryptCFCb(KVStore *pKV, int iTable, void *pArg);

/*
** kvstore_open_encrypted — open or create an encrypted store.
*/
int kvstore_open_encrypted(
  const char *zFilename,
  const void *pPassword, int nPassword,
  KVStore **ppKV,
  const KVStoreConfig *pConfig
){
  if( !zFilename || !pPassword || nPassword <= 0 || !ppKV ) return KVSTORE_ERROR;

  /* Open the store normally (no encryption yet).
  ** Use allowEncrypted=1 to bypass the plain-open encryption guard. */
  KVStoreConfig encCfg = pConfig ? *pConfig : (KVStoreConfig){0};
  encCfg.allowEncrypted = 1;
  int rc = kvstore_open_v2(zFilename, ppKV, &encCfg);
  if( rc != KVSTORE_OK ) return rc;

  KVStore *pKV = *ppKV;

  /* Determine if this is a new, existing encrypted, or existing plain store.
  ** - Auth CF exists             → existing encrypted store (verify password)
  ** - Auth CF absent, no data   → fresh empty file (create encrypted)
  ** - Auth CF absent, has data  → existing plain store → AUTH_FAILED
  */
  KV_ENTER(pKV);
  if( pKV->inTrans == 0 ){
    sqlite3BtreeBeginTrans(pKV->pBt, 0, 0);
    pKV->inTrans = 1;
  }
  KVColumnFamily *pProbe = NULL;
  int probeRc = kvstoreCfOpenInternal(pKV, SNKV_AUTH_CF_NAME, &pProbe);
  int isNew = (probeRc == KVSTORE_NOTFOUND);
  if( probeRc == KVSTORE_OK ){
    /* Auth CF exists but may be empty (after kvstore_remove_encryption which
    ** clears all auth keys but leaves the CF table in the metadata).
    ** If it has no salt, treat as new so we can set up fresh auth. */
    void *pSaltTest = NULL; int nSaltTest = 0;
    int saltRc = kvstoreRawBtreeGet(pKV, pProbe->iTable,
                                    SNKV_AUTH_KEY_SALT, (int)strlen(SNKV_AUTH_KEY_SALT),
                                    &pSaltTest, &nSaltTest);
    if( pSaltTest ) sqlite3_free(pSaltTest);
    if( saltRc == KVSTORE_NOTFOUND ) isNew = 1;
    kvstoreFreeCFStruct(pProbe);
  }
  /* Fresh auth setup means ALL pre-existing data anywhere in the store is
  ** plaintext and must be re-encrypted — not just the default CF.  Checking
  ** only the default CF's row count bricks stores whose data lives in user
  ** CFs: bEncrypted is set, every read attempts decryption of plaintext,
  ** and returns KVSTORE_AUTH_FAILED/CORRUPT.  On a truly empty database the
  ** encrypt pass below costs one cursor open per CF — negligible. */
  int isPlainReencrypt = isNew;
  KV_LEAVE(pKV);

  /* Set up auth CF, derive key, set bEncrypted=1 */
  rc = kvstoreEncSetupAuth(pKV, pPassword, nPassword, isNew);
  if( rc != KVSTORE_OK ){
    kvstore_close(pKV);
    *ppKV = NULL;
    return rc;
  }

  /* If we just set up auth on an existing plain store, encrypt all user data */
  if( isPlainReencrypt ){
    KV_ENTER(pKV);
    int autoTrans = 0;
    int enc_rc = kvstoreEnsureWrite(pKV, &autoTrans);
    if( enc_rc == KVSTORE_OK ){
      enc_rc = kvstoreRewriteCFTable(pKV, pKV->pDefaultCF->iTable, NULL, pKV->aEncKey);
      if( enc_rc == KVSTORE_OK )
        enc_rc = kvstoreForEachUserCF(pKV, kvstoreEncryptCFCb, (void*)pKV->aEncKey, 1);
      enc_rc = kvstoreFinishWrite(pKV, autoTrans, enc_rc);
    }
    KV_LEAVE(pKV);
    if( enc_rc != KVSTORE_OK ){
      kvstore_close(pKV);
      *ppKV = NULL;
      rc = enc_rc;
    }
  }
  return rc;
}

/*
** kvstore_is_encrypted — return 1 if pKV was opened encrypted.
*/
int kvstore_is_encrypted(KVStore *pKV){
  if( !pKV ) return 0;
  return pKV->bEncrypted;
}

/*
** kvstoreRewriteCFTable — rewrite every value in one CF in place.
**
**   aOldKey != NULL : each stored value is decrypted with aOldKey first
**                     (values shorter than SNKV_ENC_OVERHEAD are left alone).
**   aNewKey != NULL : the (plaintext) value is then encrypted with aNewKey.
**
** So (NULL, k) encrypts, (old, new) re-encrypts and (old, NULL) decrypts.
**
** Processes one entry at a time: position a read cursor just past the last
** processed key, copy one entry out, close the cursor, then write the new
** blob.  No cursor stays open across a write, so value size changes (which
** split or merge pages) cannot disturb the iteration.  Every write error is
** returned to the caller.
**
** Memory: one cursor and three grow-only scratch buffers are reused for the
** whole table, so the peak is about two copies of the largest entry and the
** heap is not churned once per entry (matters on small embedded heaps).
** Re-encryption keeps the value size, so it rewrites the copied blob in
** place and needs no second blob buffer.
**
** The caller holds pKV->pMutex and an active write transaction.
*/
static int kvstoreRewriteCFTable(
  KVStore *pKV,
  int iTable,
  const uint8_t *aOldKey,
  const uint8_t *aNewKey
){
  unsigned char *pBuf = NULL;  int nBufAlloc = 0;   /* copied entry blob */
  unsigned char *pNew = NULL;  int nNewAlloc = 0;   /* rebuilt entry blob */
  unsigned char *pLast = NULL; int nLastAlloc = 0;  /* last processed key */
  int nLastKey = -1;           /* -1: nothing processed yet */
  int rc = KVSTORE_OK;

  BtCursor *pCur = kvstoreAllocCursor();
  if( !pCur ) return SQLITE_NOMEM;

  for(;;){
    int res = 0;
    rc = sqlite3BtreeCursor(pKV->pBt, iTable, 0, pKV->pKeyInfo, pCur);
    if( rc != SQLITE_OK ) break;
    if( nLastKey < 0 ){
      rc = sqlite3BtreeFirst(pCur, &res);
    } else {
      rc = kvstoreSeekAfter(pCur, pKV->pKeyInfo, pLast, nLastKey, &res);
    }
    if( rc != SQLITE_OK || res ) break;            /* error, or no more rows */

    u32 payloadSz = kvstorePayloadSize(pCur);
    if( payloadSz < 4 || payloadSz > INT_MAX ){ rc = KVSTORE_CORRUPT; break; }
    rc = kvstoreGrowBuf(&pBuf, &nBufAlloc, (i64)payloadSz);
    if( rc != KVSTORE_OK ) break;
    rc = sqlite3BtreePayload(pCur, 0, payloadSz, pBuf);
    sqlite3BtreeCloseCursor(pCur);                 /* close before writing */
    sqlite3BtreeCursorZero(pCur);
    if( rc != SQLITE_OK ) break;

    int kLen = kvstoreGetLen(pBuf);
    int vLen = (int)payloadSz - 4 - kLen;
    if( kLen < 0 || vLen < 0 ){ rc = KVSTORE_CORRUPT; break; }
    unsigned char *pKey = pBuf + 4;
    unsigned char *pVal = pBuf + 4 + kLen;

    /* Each step must move strictly past the last processed key.  In a
    ** damaged B-tree whose keys are out of order the seek can land on an
    ** earlier row; rewriting it again (encryption grows the value every
    ** time) would loop forever and keep growing the file. */
    if( nLastKey >= 0 ){
      int n = kLen < nLastKey ? kLen : nLastKey;
      int c = memcmp(pKey, pLast, (size_t)n);
      if( c < 0 || (c == 0 && kLen <= nLastKey) ){ rc = KVSTORE_CORRUPT; break; }
    }

    rc = kvstoreGrowBuf(&pLast, &nLastAlloc, kLen > 0 ? kLen : 1);
    if( rc != KVSTORE_OK ) break;
    memcpy(pLast, pKey, kLen);
    nLastKey = kLen;

    int doRewrite = aOldKey ? (vLen >= SNKV_ENC_OVERHEAD) : (vLen > 0);
    if( !doRewrite ) continue;

    /* Build the new entry blob [hdr][key][value].  Decryption and
    ** re-encryption happen inside the copied entry itself (pBuf): no
    ** plaintext buffer, and only encryption (which grows the value by
    ** SNKV_ENC_OVERHEAD bytes) needs a second blob. */
    unsigned char *pBlob = pBuf;
    i64 nBlob = payloadSz;
    if( aOldKey && aNewKey ){
      /* Decrypt the ciphertext onto itself, then encrypt it again in the
      ** same place under a fresh nonce: [nonce][text][mac] keeps its size. */
      int nText = vLen - SNKV_ENC_OVERHEAD;
      uint8_t *pText = pVal + SNKV_ENC_NONCE_LEN;
      uint8_t *pMac  = pVal + vLen - SNKV_ENC_MAC_LEN;
      if( crypto_aead_unlock(pText, pMac, aOldKey, pVal, NULL, 0,
                             pText, (size_t)nText) != 0 ){
        rc = KVSTORE_AUTH_FAILED; break;
      }
      if( platformRandBytes(pVal, SNKV_ENC_NONCE_LEN) != 0 ){
        rc = KVSTORE_ERROR; break;                 /* never reuse a nonce */
      }
      crypto_aead_lock(pText, pMac, aNewKey, pVal, NULL, 0,
                       pText, (size_t)nText);
    }else if( aOldKey ){
      int nText = kvstoreEncDecryptInPlace(pVal, aOldKey, vLen);
      if( nText < 0 ){ rc = KVSTORE_AUTH_FAILED; break; }
      nBlob = 4 + (i64)kLen + nText;
    }else{
      nBlob = 4 + (i64)kLen + vLen + SNKV_ENC_OVERHEAD;
      rc = kvstoreGrowBuf(&pNew, &nNewAlloc, nBlob);
      if( rc != KVSTORE_OK ) break;
      memcpy(pNew, pBuf, 4 + kLen);                /* same header and key */
      if( kvstoreEncEncrypt(pNew + 4 + kLen, aNewKey, pVal, vLen) != 0 ){
        rc = KVSTORE_ERROR; break;
      }
      pBlob = pNew;
    }

    /* Step 3: overwrite the entry. */
    rc = sqlite3BtreeCursor(pKV->pBt, iTable, 1, pKV->pKeyInfo, pCur);
    if( rc == SQLITE_OK ){
      BtreePayload pl; memset(&pl, 0, sizeof(pl));
      pl.pKey = pBlob; pl.nKey = nBlob;
      rc = sqlite3BtreeInsert(pCur, &pl, 0, 0);
      sqlite3BtreeCloseCursor(pCur);
      sqlite3BtreeCursorZero(pCur);
    }
    if( rc != SQLITE_OK ) break;
  }

  if( pNew ){ kvstoreEncWipe(pNew, nNewAlloc); sqlite3_free(pNew); }
  if( pBuf ){ kvstoreEncWipe(pBuf, nBufAlloc); sqlite3_free(pBuf); }
  sqlite3_free(pLast);
  kvstoreFreeCursor(pCur);
  return rc;
}

/*
** kvstoreForEachUserCF — call fn(pKV, iTable, pArg) for every user CF
** registered in the metadata table (all CFs except the default CF).
** Caller MUST hold pKV->pMutex and be in a write transaction.
** fn() must return KVSTORE_OK to continue; any other value stops iteration.
** If bSkipPlain is non-zero, the CFs that are always stored in plaintext are
** skipped: the auth CF (__snkv_auth__) and the TTL indexes (__snkv_ttl_k__*,
** __snkv_ttl_e__*).  Every other CF holds user data and is visited, including
** the vector store's hidden __snkv_vec_*__ CFs.
*/
static int kvstoreForEachUserCF(KVStore *pKV, kvstoreCFIterFn fn, void *pArg,
                                int bSkipPlain){
  BtCursor *pCur = kvstoreAllocCursor();
  if( !pCur ) return SQLITE_NOMEM;

  int rc = sqlite3BtreeCursor(pKV->pBt, pKV->iMetaTable, 0, 0, pCur);
  if( rc != SQLITE_OK ){ kvstoreFreeCursor(pCur); return rc; }

  int res = 0;
  rc = sqlite3BtreeFirst(pCur, &res);
  while( rc == SQLITE_OK && !res ){
    u32 payloadSz = kvstorePayloadSize(pCur);
    if( (int)payloadSz >= 8 ){
      unsigned char hdr[4];
      rc = sqlite3BtreePayload(pCur, 0, 4, hdr);
      if( rc == SQLITE_OK ){
        int nameLen = kvstoreGetLen(hdr);
        if( nameLen >= 0 && (i64)payloadSz >= 4 + (i64)nameLen + 4 ){
          /* Optionally skip the always-plaintext CFs (auth, TTL indexes). */
          int skip = 0;
          if( bSkipPlain && nameLen >= 11 ){
            static const char zAuth[] = SNKV_AUTH_CF_NAME;   /* 13 bytes */
            unsigned char pfx[13];
            int nPfx = nameLen < 13 ? nameLen : 13;
            if( sqlite3BtreePayload(pCur, 4, nPfx, pfx) == SQLITE_OK ){
              skip = memcmp(pfx, "__snkv_ttl_", 11) == 0
                  || (nameLen == 13 && memcmp(pfx, zAuth, 13) == 0);
            }
          }
          if( !skip ){
            unsigned char tbl[4];
            rc = sqlite3BtreePayload(pCur, 4 + nameLen, 4, tbl);
            if( rc == SQLITE_OK ){
              int iTable = kvstoreGetLen(tbl);
              int frc = fn(pKV, iTable, pArg);
              if( frc != KVSTORE_OK ){ rc = frc; break; }
            }
          }
        }
      }
    }
    if( rc != SQLITE_OK ) break;
    rc = sqlite3BtreeNext(pCur, 0);
    if( rc == SQLITE_DONE ){ rc = SQLITE_OK; break; }
  }
  kvstoreFreeCursor(pCur);
  return rc;
}

/* Callback wrappers for kvstoreForEachUserCF */
static int kvstoreReencryptCFCb(KVStore *pKV, int iTable, void *pArg){
  return kvstoreRewriteCFTable(pKV, iTable, pKV->aEncKey, (const uint8_t *)pArg);
}
static int kvstoreDecryptCFCb(KVStore *pKV, int iTable, void *pArg){
  (void)pArg;
  return kvstoreRewriteCFTable(pKV, iTable, pKV->aEncKey, NULL);
}
static int kvstoreEncryptCFCb(KVStore *pKV, int iTable, void *pArg){
  return kvstoreRewriteCFTable(pKV, iTable, NULL, (const uint8_t *)pArg);
}

/*
** kvstore_reencrypt — re-key the store with a new password.
**
** All data is already encrypted at-rest; we only need to:
**   1. Derive a new key from the new password + fresh salt.
**   2. Re-encrypt every value in every CF with the new key.
**   3. Overwrite the auth CF with the new salt+params+verify tag.
**
** This is done in a single write transaction for atomicity.
*/
int kvstore_reencrypt(
  KVStore *pKV,
  const void *pNewPassword, int nNewPassword
){
  if( !pKV || !pNewPassword || nNewPassword <= 0 ) return KVSTORE_ERROR;
  if( !pKV->bEncrypted ) return KVSTORE_ERROR;

  /* Derive new key */
  uint8_t aSalt[SNKV_ENC_SALT_LEN];
  sqlite3_randomness(SNKV_ENC_SALT_LEN, aSalt);

  uint8_t aNewKey[SNKV_ENC_KEY_LEN];
  {
    int drc = kvstoreEncDeriveKey(aNewKey, pNewPassword, nNewPassword,
                                  aSalt, SNKV_ENC_M_COST, SNKV_ENC_T_COST);
    if( drc != KVSTORE_OK ) return drc;
  }

  KV_ENTER(pKV);
  if( pKV->inTrans == 2 ){
    /* The new key only matches the data if this transaction commits.  Inside
    ** the caller's transaction a later kvstore_rollback would restore the
    ** old ciphertext while the handle keeps the new key, so refuse. */
    kvstoreSetError(pKV, "cannot reencrypt: an explicit transaction is active; "
                          "commit or rollback first");
    kvstoreEncWipe(aNewKey, SNKV_ENC_KEY_LEN);
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }
  int autoTrans = 0;
  int rc = kvstoreEnsureWrite(pKV, &autoTrans);
  if( rc != KVSTORE_OK ){
    kvstoreEncWipe(aNewKey, SNKV_ENC_KEY_LEN);
    KV_LEAVE(pKV);
    return rc;
  }

  /* Keep the old key so the handle can go back to it if anything fails. */
  uint8_t aOldKey[SNKV_ENC_KEY_LEN];
  memcpy(aOldKey, pKV->aEncKey, SNKV_ENC_KEY_LEN);

  /* Re-encrypt default CF and all other CFs.  Plaintext values (TTL
  ** timestamps, auth salt/params) are shorter than SNKV_ENC_OVERHEAD and are
  ** left untouched by kvstoreRewriteCFTable. */
  rc = kvstoreRewriteCFTable(pKV, pKV->pDefaultCF->iTable, aOldKey, aNewKey);
  if( rc != KVSTORE_OK ) goto reenc_done;
  rc = kvstoreForEachUserCF(pKV, kvstoreReencryptCFCb, (void*)aNewKey, 0);
  if( rc != KVSTORE_OK ) goto reenc_done;

  /* Update auth CF: new salt + params + verify tag (with new key temporarily) */
  {
    KVColumnFamily *pAuthCF = NULL;
    rc = kvstoreCreateOrOpenHiddenCF(pKV, SNKV_AUTH_CF_NAME, &pAuthCF);
    if( rc != KVSTORE_OK ) goto reenc_done;

    /* Write new salt + params in PLAINTEXT */
    rc = kvstoreRawBtreePutPlain(pKV, pAuthCF->iTable,
                            SNKV_AUTH_KEY_SALT, (int)strlen(SNKV_AUTH_KEY_SALT),
                            aSalt, SNKV_ENC_SALT_LEN);
    unsigned char params[8];
    uint32_t mC = SNKV_ENC_M_COST, tC = SNKV_ENC_T_COST;
    params[0]=(mC>>24)&0xFF; params[1]=(mC>>16)&0xFF; params[2]=(mC>>8)&0xFF; params[3]=mC&0xFF;
    params[4]=(tC>>24)&0xFF; params[5]=(tC>>16)&0xFF; params[6]=(tC>>8)&0xFF; params[7]=tC&0xFF;
    if( rc == KVSTORE_OK )
      rc = kvstoreRawBtreePutPlain(pKV, pAuthCF->iTable,
                              SNKV_AUTH_KEY_PARAMS, (int)strlen(SNKV_AUTH_KEY_PARAMS),
                              params, 8);
    /* Swap to new key, write verify tag encrypted with new key */
    if( rc == KVSTORE_OK ){
      memcpy(pKV->aEncKey, aNewKey, SNKV_ENC_KEY_LEN);
      rc = kvstoreRawBtreePut(pKV, pAuthCF->iTable,
                              SNKV_AUTH_KEY_VERIFY, (int)strlen(SNKV_AUTH_KEY_VERIFY),
                              SNKV_AUTH_VERIFY, SNKV_AUTH_VERIFY_LEN);
    }
    kvstoreFreeCFStruct(pAuthCF);
  }

reenc_done:
  kvstoreEncWipe(aNewKey, SNKV_ENC_KEY_LEN);
  rc = kvstoreFinishWrite(pKV, autoTrans, rc);
  if( rc != KVSTORE_OK ){
    /* Nothing was committed: the data is still under the old key. */
    memcpy(pKV->aEncKey, aOldKey, SNKV_ENC_KEY_LEN);
    kvstoreSetError(pKV, "reencrypt failed: error %d; old key kept", rc);
  }
  kvstoreEncWipe(aOldKey, SNKV_ENC_KEY_LEN);
  KV_LEAVE(pKV);
  return rc;
}

/*
** kvstore_remove_encryption — decrypt all values and strip the auth CF.
** Runs in its own write transaction.  On any failure nothing is committed
** and the handle stays encrypted with its current key.
*/
int kvstore_remove_encryption(KVStore *pKV){
  if( !pKV ) return KVSTORE_ERROR;
  if( !pKV->bEncrypted ) return KVSTORE_ERROR;

  KV_ENTER(pKV);
  if( pKV->inTrans == 2 ){
    kvstoreSetError(pKV, "cannot remove encryption: an explicit transaction "
                          "is active; commit or rollback first");
    KV_LEAVE(pKV);
    return KVSTORE_ERROR;
  }
  int autoTrans = 0;
  int rc = kvstoreEnsureWrite(pKV, &autoTrans);
  if( rc != KVSTORE_OK ){
    KV_LEAVE(pKV);
    return rc;
  }

  /* Decrypt default CF and all other CFs in place (values shorter than
  ** SNKV_ENC_OVERHEAD were never encrypted and are left alone). */
  rc = kvstoreRewriteCFTable(pKV, pKV->pDefaultCF->iTable, pKV->aEncKey, NULL);
  if( rc != KVSTORE_OK ) goto remenc_done;
  rc = kvstoreForEachUserCF(pKV, kvstoreDecryptCFCb, NULL, 0);
  if( rc != KVSTORE_OK ) goto remenc_done;

  /* Delete contents of auth CF (clear all auth metadata) */
  {
    static const char *azAuthKey[3] = {
      SNKV_AUTH_KEY_VERIFY, SNKV_AUTH_KEY_PARAMS, SNKV_AUTH_KEY_SALT
    };
    KVColumnFamily *pAuthCF = NULL;
    int arc = kvstoreCfOpenInternal(pKV, SNKV_AUTH_CF_NAME, &pAuthCF);
    if( arc == KVSTORE_OK ){
      for( int i = 0; i < 3 && rc == KVSTORE_OK; i++ ){
        rc = kvstoreRawBtreeDelete(pKV, pAuthCF->iTable,
                                   azAuthKey[i], (int)strlen(azAuthKey[i]));
        if( rc == KVSTORE_NOTFOUND ) rc = KVSTORE_OK;
      }
      kvstoreFreeCFStruct(pAuthCF);
    }else if( arc != KVSTORE_NOTFOUND ){
      rc = arc;
    }
  }

remenc_done:
  rc = kvstoreFinishWrite(pKV, autoTrans, rc);
  if( rc == KVSTORE_OK ){
    /* Committed: new writes are plaintext from now on. */
    kvstoreEncWipe(pKV->aEncKey, SNKV_ENC_KEY_LEN);
    pKV->bEncrypted = 0;
  }else{
    kvstoreSetError(pKV, "remove_encryption failed: error %d; store is "
                          "still encrypted", rc);
  }
  KV_LEAVE(pKV);
  return rc;
}
