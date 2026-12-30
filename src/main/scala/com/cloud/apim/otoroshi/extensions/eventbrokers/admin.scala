package com.cloud.apim.otoroshi.extensions.eventbrokers

import otoroshi.actions.ApiActionContextCapable
import otoroshi.models.ApiKey
import play.api.mvc.RequestHeader

/**
 * A call of an admin api route of the extension, with the rights of its caller, read as the generic admin api reads
 * them: the ones of the api key (its `otoroshi-access-rights` metadata, no restriction without), or of the user the
 * backoffice makes the call for, in the tenant of the `Otoroshi-Tenant` header.
 */
final case class AdminCall(apiKey: ApiKey, request: RequestHeader) extends ApiActionContextCapable
