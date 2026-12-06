/*
 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

     http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing, software
 distributed under the License is distributed on an "AS IS" BASIS,
 WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 See the License for the specific language governing permissions and
 limitations under the License.
*/

package common

const (
	Empty = ""

	Wildcard              = "*"
	Separator             = ","
	Space                 = " "
	AnonymousUser         = "nobody"
	AnonymousGroup        = "nogroup"
	RecoveryQueue         = "@recovery@"
	RecoveryQueueFull     = "root." + RecoveryQueue
	DefaultPlacementQueue = "root.default"
	LdapHost              = "Host"
	LdapPort              = "Port"
	LdapBaseDN            = "BaseDN"
	LdapFilter            = "Filter"
	LdapGroupAttr         = "GroupAttr"
	LdapReturnAttr        = "ReturnAttr"
	LdapBindUser          = "BindUser"
	LdapBindPassword      = "BindPassword"
	LdapInsecure          = "Insecure"
	LdapSSL               = "SSL"
)

// RequestReadLimit for http request body size: 10Mb for an uncompressed config object
// must be int64, calculation only works for specific multipliers
const RequestReadLimit = int64(10 * 1024 * 1024)

const (
	DefaultLdapHost         = "localhost"
	DefaultLdapPort         = 389
	DefaultLdapBaseDN       = "dc=example,dc=com"
	DefaultLdapFilter       = "(&(sAMAccountName=%s))"
	DefaultLdapGroupAttr    = "memberOf"
	DefaultLdapBindUser     = "admin"
	DefaultLdapBindPassword = "admin"
	DefaultLdapInsecure     = false
	DefaultLdapSSL          = false
	DefaultLdapUserUID      = "1211"
)

var (
	LdapMountPath         = "/run/secrets/ldap"
	DefaultLdapReturnAttr = []string{"memberOf"}
)
