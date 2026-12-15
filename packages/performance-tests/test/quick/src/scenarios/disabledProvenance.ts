/*---------------------------------------------------------------------------------------------
 * Copyright (c) Bentley Systems, Incorporated. All rights reserved.
 * See LICENSE.md in the project root for license terms and full copyright notice.
 *--------------------------------------------------------------------------------------------*/

/** Perf campaign only: 2.0 dev baselines before #500 spell this option `noProvenance`. */
export const disabledProvenance = {
  enableProvenance: false,
  noProvenance: true,
} as const;
