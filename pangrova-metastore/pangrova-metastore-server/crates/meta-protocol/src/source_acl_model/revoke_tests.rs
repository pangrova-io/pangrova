use super::*;

#[test]
fn complete_parent_rosters_preserve_unselected_grants_and_reject_missing_edges(){
    let actor="owner";let when=InstantValue{epoch_second:1,nano:0};
    let table=TableIdentity{tenant:"tenant".into(),catalog:"lake".into(),schema:"raw".into(),table:"data".into()};
    let grant=|id,privilege:&str,parent_grant_id|OriginalGrant{
        id,privilege:privilege.into(),object_type:"TABLE".into(),catalog:Some(table.catalog.clone()),
        schema:Some(table.schema.clone()),table:Some(table.table.clone()),column:None,
        with_grant_option:false,cascade_revoke:false,granted_by:Some(actor.into()),granted_at:when,parent_grant_id,
    };
    let tenant=TenantAuthority{tenant:table.tenant.clone(),active:true,allowed_catalogs:vec![],allowed_schemas:vec![]};
    let membership=TenantMembership{tenant:table.tenant.clone(),principal:actor.into(),role:"member".into()};
    let direct=DirectRoleAssignments{principal:actor.into(),roles:vec!["owners".into()]};
    let owner=RoleGrants{role:"owners".into(),grants:vec![grant(1,"OWNER",None)]};
    let roles=[&owner];let acl=CurrentAcl{tenant:&tenant,membership:&membership,direct_roles:&direct,role_grants:&roles};
    for (count,parent_count) in [(4_096usize,1usize),(4_096,256)]{
        let mut parents:Vec<_>=(0..parent_count).map(|i|GrantChildren{parent:i as u64+2,children:vec![]}).collect();
        let mut target=RoleGrants{role:"readwrite".into(),grants:vec![]};
        let mut children=vec![];let mut expected_role=vec![];
        let mut expected_parents=parents.clone();
        for i in 0..count{
            let id=10_000+i as u64;let ordinal=i%parent_count;
            let selected=i%7!=0;let g=grant(id,if selected{"INSERT"}else{"SELECT"},Some(parents[ordinal].parent));
            parents[ordinal].children.push(id);
            if selected{children.push(GrantChildren{parent:id,children:vec![]});}
            else{expected_role.push(g.clone());expected_parents[ordinal].children.push(id);}
            target.grants.push(g);
        }
        let plan=acl.plan_revoke_insert(actor,&table,&target,&children,&parents).unwrap();
        assert_eq!(plan.role.role,target.role);assert_eq!(plan.role.grants,expected_role);
        assert_eq!(plan.removed_grants,children.iter().map(|g|g.parent).collect::<Vec<_>>());
        assert_eq!(plan.parent_updates,expected_parents);
        // A disjoint legitimate sibling must not mask an absent selected edge.
        let pristine=parents.clone();
        let removed=children[children.len()/2].parent;
        let p=&mut parents[(removed as usize-10_000)%parent_count].children;
        let pos=p.binary_search(&removed).unwrap();p.remove(pos);
        assert!(matches!(acl.plan_revoke_insert(actor,&table,&target,&children,&parents),Err(CodecError::Inconsistent)));
        // RESTRICT: a selected grant with a child never becomes a terminal grant.
        children[0].children.push(20_000);
        assert!(matches!(acl.plan_revoke_insert(actor,&table,&target,&children,&pristine),Err(CodecError::Inconsistent)));
    }
}
