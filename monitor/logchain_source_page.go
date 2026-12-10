package monitor

import (
	"strconv"
)

// Preserve NULL duration and optional upstream ID. The stable aliases form
// the wire schema of the packed page consumed by decodeLogChainSourceRow.
func logChainSourceColumns(upstreamColumn string, withUpstream bool) string {
	cols := " id, created_at, COALESCE(type,0) AS c_type, COALESCE(user_id,0) AS c_uid," +
		" COALESCE(username,'') AS c_uname, COALESCE(`group`,'') AS c_group," +
		" COALESCE(token_name,'') AS c_token, COALESCE(channel_id,0) AS c_chid," +
		" COALESCE(model_name,'') AS c_model, COALESCE(prompt_tokens,0) AS c_pt," +
		" COALESCE(completion_tokens,0) AS c_ct, use_time AS c_ut," +
		// Keep quota nullable on the wire. A SQL NULL means the source did not
		// record a charge, while a real zero is an observed zero charge. The
		// admin page and its copy projection must preserve that distinction.
		" COALESCE(is_stream,0) AS c_stream, quota AS c_quota," +
		" COALESCE(content,'') AS c_content, COALESCE(other,'') AS c_other," +
		" COALESCE(request_id,'') AS c_reqid"
	if withUpstream {
		cols += ", " + upstreamColumn + " AS c_upreqid"
	}
	return cols
}

// Keep the bounded page as a row stream. The inner query has already applied
// every predicate, the stable cursor order, and LIMIT n+1. The outer query
// only adds the fixed protocol projection needed by the decoder. In
// particular, it must not materialize the whole page as one JSON value.
func logChainPackedPageQuery(page string, options ...bool) string {
	asc := false
	if len(options) > 1 {
		asc = options[1]
	}
	return "SELECT /*+ MAX_EXECUTION_TIME(" + strconv.Itoa(logChainQueryTimeoutMS) + ") */ " +
		"logchain_page.*, " + logChainPageProtocolSQL() + " AS c_protocol FROM (" + page + ") logchain_page " +
		logChainOrderBySQL(asc)
}
