-- Fail atomically on legacy invalid references; never invent approval evidence.
ALTER TABLE site_usage.auth_principals ADD CONSTRAINT principal_approval_meaningful CHECK (
 translate(approval_ref,U&'\0009\000A\000B\000C\000D\0020\0085\00A0\1680\2000\2001\2002\2003\2004\2005\2006\2007\2008\2009\200A\2028\2029\202F\205F\3000','') <> ''
 AND approval_ref !~ U&'[\0001-\001F\007F-\009F]');
ALTER TABLE site_usage.auth_grants ADD CONSTRAINT grant_approval_meaningful CHECK (
 translate(approval_ref,U&'\0009\000A\000B\000C\000D\0020\0085\00A0\1680\2000\2001\2002\2003\2004\2005\2006\2007\2008\2009\200A\2028\2029\202F\205F\3000','') <> ''
 AND approval_ref !~ U&'[\0001-\001F\007F-\009F]');
