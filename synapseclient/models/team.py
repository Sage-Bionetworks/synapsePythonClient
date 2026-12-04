from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Union

from opentelemetry import trace

from synapseclient import Synapse
from synapseclient.api import (
    create_team,
    delete_membership_invitation,
    delete_team,
    get_membership_status,
    get_team,
    get_team_members,
    get_team_open_invitations,
    invite_to_team,
)
from synapseclient.core.async_utils import async_to_sync, otel_trace_method
from synapseclient.models.protocols.team_protocol import TeamSynchronousProtocol
from synapseclient.models.user import UserGroupHeader


@dataclass
class TeamMember:
    """
    Contains information about a user's membership in a Team.
    In practice the constructor is not called directly by the client.

    Attributes:
        team_id: The ID of the team
        member: An object of type [org.sagebionetworks.repo.model.UserGroupHeader](https://rest-docs.synapse.org/rest/org/sagebionetworks/repo/model/UserGroupHeader.html)
                describing the member
        is_admin: Whether the given member is an administrator of the team
    """

    team_id: Optional[int] = None
    """The ID of the team"""

    member: Optional[UserGroupHeader] = None
    """An object of type [org.sagebionetworks.repo.model.UserGroupHeader](https://rest-docs.synapse.org/rest/org/sagebionetworks/repo/model/UserGroupHeader.html)"""

    is_admin: Optional[bool] = None
    """Whether the given member is an administrator of the team"""

    def fill_from_dict(self, synapse_team_member: dict[str, str]) -> "TeamMember":
        self.team_id = (
            int(synapse_team_member.get("teamId", None))
            if synapse_team_member.get("teamId", None)
            else None
        )
        self.member = UserGroupHeader().fill_from_dict(
            synapse_team_member.get("member", None)
        )
        self.is_admin = synapse_team_member.get("isAdmin", None)
        return self


@dataclass
class TeamMembershipStatus:
    """
    Contains information about a user's membership status in a Team.
    Represents a [Synapse TeamMembershipStatus](<https://rest-docs.synapse.org/rest/org/sagebionetworks/repo/model/TeamMembershipStatus.html>).
    User definable fields are:

    Attributes:
        team_id: The id of the Team.
        user_id: The principal id of the user.
        is_member: true if and only if the user is a member of the team
        has_open_invitation: true if and only if the user has an open invitation to join the team
        has_open_request: true if and only if the user has an open request to join the team
        can_join: true if and only if the user requesting this status information can join the user to the team
        membership_approval_required: true if and only if team admin approval is required for the user to join the team
        has_unmet_access_requirement: true if and only if there is at least one unmet access requirement for the user on the team
        can_send_email: true if and only if the user can send an email to the team
    """

    team_id: Optional[str] = None
    """The ID of the team"""

    user_id: Optional[str] = None
    """The ID of the user"""

    is_member: Optional[bool] = None
    """Whether the user is a member of the team"""

    has_open_invitation: Optional[bool] = None
    """Whether the user has an open invitation to join the team"""

    has_open_request: Optional[bool] = None
    """Whether the user has an open request to join the team"""

    can_join: Optional[bool] = None
    """Whether the user can join the team"""

    membership_approval_required: Optional[bool] = None
    """Whether membership approval is required for the team"""

    has_unmet_access_requirement: Optional[bool] = None
    """Whether the user has unmet access requirements"""

    can_send_email: Optional[bool] = None
    """Whether the user can send email to the team"""

    def fill_from_dict(
        self, membership_status_dict: Dict[str, Union[str, bool]]
    ) -> "TeamMembershipStatus":
        """
        Converts a response from the REST API into this dataclass.

        Arguments:
            membership_status_dict: The response from the REST API.

        Returns:
            The TeamMembershipStatus object.
        """
        self.team_id = membership_status_dict.get("teamId", None)
        self.user_id = membership_status_dict.get("userId", None)
        self.is_member = membership_status_dict.get("isMember", None)
        self.has_open_invitation = membership_status_dict.get("hasOpenInvitation", None)
        self.has_open_request = membership_status_dict.get("hasOpenRequest", None)
        self.can_join = membership_status_dict.get("canJoin", None)
        self.membership_approval_required = membership_status_dict.get(
            "membershipApprovalRequired", None
        )
        self.has_unmet_access_requirement = membership_status_dict.get(
            "hasUnmetAccessRequirement", None
        )
        self.can_send_email = membership_status_dict.get("canSendEmail", None)
        return self


@dataclass
class MembershipInvitation:
    """
    An invitation for a user to join a Team.
    Represents a [Synapse MembershipInvitation](<https://rest-docs.synapse.org/rest/org/sagebionetworks/repo/model/MembershipInvitation.html>).
    In practice the constructor is not called directly by the client.

    Attributes:
        id: The id of the MembershipInvitation.
        team_id: The id of the Team which the user is invited to join.
        invitee_id: The principal ID of the user being invited to join the Team.
        invitee_email: The email address of the user being invited to join the Team.
        message: The invitation message (optional).
        expires_on: The date this invitation expires (optional).
        created_on: The date this MembershipInvitation was created.
        created_by: The ID of the user that created this MembershipInvitation.
    """

    id: str | None = None
    """The id of the MembershipInvitation."""

    team_id: str | None = None
    """The id of the Team which the user is invited to join."""

    invitee_id: str | None = None
    """The principal ID of the user being invited to join the Team."""

    invitee_email: str | None = None
    """The email address of the user being invited to join the Team."""

    message: str | None = None
    """The invitation message (optional)."""

    expires_on: str | None = None
    """The date this invitation expires (optional)."""

    created_on: str | None = None
    """The date this MembershipInvitation was created."""

    created_by: str | None = None
    """The ID of the user that created this MembershipInvitation."""

    def fill_from_dict(
        self, membership_invitation: dict[str, str]
    ) -> "MembershipInvitation":
        """
        Converts a response from the REST API into this dataclass.

        Arguments:
            membership_invitation: The response from the REST API.

        Returns:
            The MembershipInvitation object.
        """
        self.id = membership_invitation.get("id", None)
        self.team_id = membership_invitation.get("teamId", None)
        self.invitee_id = membership_invitation.get("inviteeId", None)
        self.invitee_email = membership_invitation.get("inviteeEmail", None)
        self.message = membership_invitation.get("message", None)
        self.expires_on = membership_invitation.get("expiresOn", None)
        self.created_on = membership_invitation.get("createdOn", None)
        self.created_by = membership_invitation.get("createdBy", None)
        return self


@dataclass
@async_to_sync
class Team(TeamSynchronousProtocol):
    """
    Represents a [Synapse Team](https://rest-docs.synapse.org/rest/org/sagebionetworks/repo/model/Team.html).
    User definable fields are:

    Attributes:
        id: The ID of the team
        name: The name of the team
        description: A short description of the team
        icon: A file handle ID for the icon image of the team
        can_public_join: True if members can join without an invitation or approval
        can_request_membership: True if users can create a membership request to join
        etag: Synapse employs an Optimistic Concurrency Control (OCC) scheme to handle
            concurrent updates Since the E-Tag changes every time an entity is updated
            it is used to detect when a client's current representation of an entity
            is out-of-date.
        created_on: The date this team was created
        modified_on: The date this team was last modified
        created_by: The ID of the user that created this team
        modified_by: The ID of the user that last modified this team

    Example: Create a new team
        &nbsp;
        Create a new team on Synapse by storing a Team object with a name.
        ```python
        from synapseclient.models import Team
        from synapseclient import Synapse

        syn = Synapse()
        syn.login()

        team = Team(
            name="My Uniquely Named Team",
            description="A team for my project collaborators",
        )
        created_team = team.create()
        ```

    Example: Get a team by ID or name
        &nbsp;
        Retrieve an existing team using either its ID or its name.
        ```python
        from synapseclient.models import Team
        from synapseclient import Synapse

        syn = Synapse()
        syn.login()

        team_by_id = Team.from_id(id=123456)
        team_by_name = Team.from_name(name="My Uniquely Named Team")
        ```

    Example: List the members of a team and invite a new one
        &nbsp;
        List current team members and send an invitation to a new user.
        ```python
        from synapseclient.models import Team
        from synapseclient import Synapse

        syn = Synapse()
        syn.login()

        team = Team.from_id(id=123456)
        for member in team.members():
            print(member.member.user_name)

        team.invite(user="my_username", message="Please join my team!")
        ```

    Example: Delete a team
        &nbsp;
        Delete a team you no longer need.
        ```python
        from synapseclient.models import Team
        from synapseclient import Synapse

        syn = Synapse()
        syn.login()

        team = Team.from_id(id=123456)
        team.delete()
        ```
    """

    id: Optional[int] = None
    """The ID of the team"""

    name: Optional[str] = None
    """The name of the team"""

    description: Optional[str] = None
    """A short description of the team"""

    icon: Optional[str] = None
    """A file handle ID for the icon image of the team"""

    can_public_join: Optional[bool] = False
    """True if members can join without an invitation or approval"""

    can_request_membership: Optional[bool] = True
    """True if users can create a membership request to join"""

    etag: Optional[str] = None
    """
    Synapse employs an Optimistic Concurrency Control (OCC) scheme to handle
    concurrent updates Since the E-Tag changes every time an entity is updated it is
    used to detect when a client's current representation of an entity is out-of-date.
    """

    created_on: Optional[str] = None
    """The date this team was created"""

    modified_on: Optional[str] = None
    """The date this team was last modified"""

    created_by: Optional[str] = None
    """The ID of the user that created this team"""

    modified_by: Optional[str] = None
    """The ID of the user that last modified this team"""

    def fill_from_dict(self, synapse_team: dict[str, str]) -> "Team":
        """
        Converts a response from the REST API into this dataclass.

        Arguments:
            synapse_team: The response from the REST API.

        Returns:
            The Team object.
        """
        self.id = (
            int(synapse_team.get("id", None)) if synapse_team.get("id", None) else None
        )
        self.name = synapse_team.get("name", None)
        self.description = synapse_team.get("description", None)
        self.icon = synapse_team.get("icon", None)
        self.can_public_join = synapse_team.get("canPublicJoin", False)
        self.can_request_membership = synapse_team.get("canRequestMembership", True)
        self.etag = synapse_team.get("etag", None)
        self.created_on = synapse_team.get("createdOn", None)
        self.modified_on = synapse_team.get("modifiedOn", None)
        self.created_by = synapse_team.get("createdBy", None)
        self.modified_by = synapse_team.get("modifiedBy", None)
        return self

    @otel_trace_method(
        method_to_trace_name=lambda self, **kwargs: f"Team_Create: {self.name}"
    )
    async def create_async(self, *, synapse_client: Optional[Synapse] = None) -> "Team":
        """Creates a new team on Synapse.

        Arguments:
            synapse_client: If not passed in and caching was not disabled by
                `Synapse.allow_client_caching(False)` this will use the last created
                instance from the Synapse class constructor.

        Returns:
            Team: The Team object.

        Example: Create a new team
            &nbsp;
            Create a new team on Synapse by storing a Team object with a name.
            ```python
            import asyncio
            from synapseclient import Synapse
            from synapseclient.models import Team

            syn = Synapse()
            syn.login()

            async def create_team():
                team = await Team(
                    name="My Uniquely Named Team",
                    description="A team for my project collaborators",
                    can_public_join=False,
                ).create_async()
                return team

            new_team = asyncio.run(create_team())
            ```
        """
        trace.get_current_span().set_attributes(
            {
                "synapse.name": self.name or "",
                "synapse.id": self.id or "",
            }
        )
        team = await create_team(
            name=self.name,
            description=self.description,
            icon=self.icon,
            can_public_join=self.can_public_join,
            can_request_membership=self.can_request_membership,
            synapse_client=synapse_client,
        )
        self.fill_from_dict(synapse_team=team)
        return self

    @otel_trace_method(
        method_to_trace_name=lambda self, **kwargs: f"Team_Delete: {self.id}"
    )
    async def delete_async(self, *, synapse_client: Optional[Synapse] = None) -> None:
        """Deletes a team from Synapse.

        Arguments:
            synapse_client: If not passed in and caching was not disabled by
                `Synapse.allow_client_caching(False)` this will use the last created
                instance from the Synapse class constructor.

        Returns:
            None

        Example: Delete a team by ID
            &nbsp;
            Delete a team using its ID.
            ```python
            import asyncio
            from synapseclient import Synapse
            from synapseclient.models import Team

            syn = Synapse()
            syn.login()

            async def delete_team():
                await Team(id=123456).delete_async()

            asyncio.run(delete_team())
            ```

        Example: Get and then delete a team
            &nbsp;
            If you do not have the ID of the team, you can first retrieve it from
            Synapse by name. That will populate the ID attribute in your Team object,
            at which point you can delete it.
            ```python
            import asyncio
            from synapseclient import Synapse
            from synapseclient.models import Team

            syn = Synapse()
            syn.login()

            async def get_and_delete_team():
                team = await Team.from_name_async(name="My Uniquely Named Team")
                await team.delete_async()

            asyncio.run(get_and_delete_team())
            ```
        """
        await delete_team(id=self.id, synapse_client=synapse_client)

    @otel_trace_method(
        method_to_trace_name=lambda self, **kwargs: f"Team_Get: {self.id if self.id else self.name}"
    )
    async def get_async(self, *, synapse_client: Optional[Synapse] = None) -> "Team":
        """
        Gets a Team from Synapse by ID or Name. If both are added to the Team instance
        it will use the ID.

        Arguments:
            synapse_client: If not passed in and caching was not disabled by
                `Synapse.allow_client_caching(False)` this will use the last created
                instance from the Synapse class constructor.

        Raises:
            ValueError: If the Team object has neither an id nor a name.

        Returns:
            Team: The Team object.

        Example: Get a team by ID
            &nbsp;
            Retrieve an existing team using its ID.
            ```python
            import asyncio
            from synapseclient import Synapse
            from synapseclient.models import Team

            syn = Synapse()
            syn.login()

            async def get_team():
                team = await Team(id=123456).get_async()
                return team

            my_team = asyncio.run(get_team())
            ```

        Example: Get a team by name
            &nbsp;
            Retrieve an existing team using its name.
            ```python
            import asyncio
            from synapseclient import Synapse
            from synapseclient.models import Team

            syn = Synapse()
            syn.login()

            async def get_team():
                team = await Team(name="My Uniquely Named Team").get_async()
                return team

            my_team = asyncio.run(get_team())
            ```
        """
        if self.id:
            api_team = await get_team(id=self.id, synapse_client=synapse_client)
            return self.fill_from_dict(api_team)
        elif self.name:
            api_team = await get_team(id=self.name, synapse_client=synapse_client)
            return self.fill_from_dict(api_team)
        raise ValueError("Team must have either an id or a name")

    @classmethod
    @otel_trace_method(
        method_to_trace_name=lambda cls, id, **kwargs: f"Team_From_Id: {id}"
    )
    async def from_id_async(
        cls, id: int, *, synapse_client: Optional[Synapse] = None
    ) -> "Team":
        """Gets Team object using its integer id.

        Arguments:
            id: The id of the team.
            synapse_client: If not passed in and caching was not disabled by
                `Synapse.allow_client_caching(False)` this will use the last created
                instance from the Synapse class constructor.

        Returns:
            Team: The Team object.

        Example: Get a team by its ID
            &nbsp;
            Retrieve an existing team using its ID.
            ```python
            import asyncio
            from synapseclient import Synapse
            from synapseclient.models import Team

            syn = Synapse()
            syn.login()

            async def get_team_by_id():
                team = await Team.from_id_async(id=123456)
                return team

            my_team = asyncio.run(get_team_by_id())
            ```
        """

        return await cls(id=id).get_async(synapse_client=synapse_client)

    @classmethod
    @otel_trace_method(
        method_to_trace_name=lambda cls, name, **kwargs: f"Team_From_Name: {name}"
    )
    async def from_name_async(
        cls, name: str, *, synapse_client: Optional[Synapse] = None
    ) -> "Team":
        """Gets Team object using its string name.

        *** You will be unable to retrieve a team by name immediately after its
        creation because the fragment service is eventually consistent. If you need to
        retrieve a team immediately following creation you should use the
        [from_id][synapseclient.models.Team.from_id] method. ***

        Arguments:
            name: The name of the team.
            synapse_client: If not passed in and caching was not disabled by
                `Synapse.allow_client_caching(False)` this will use the last created
                instance from the Synapse class constructor.

        Returns:
            Team: The Team object.

        Example: Get a team by its name
            &nbsp;
            Retrieve an existing team using its name.
            ```python
            import asyncio
            from synapseclient import Synapse
            from synapseclient.models import Team

            syn = Synapse()
            syn.login()

            async def get_team_by_name():
                team = await Team.from_name_async(name="My Uniquely Named Team")
                return team

            my_team = asyncio.run(get_team_by_name())
            ```
        """
        return await cls(name=name).get_async(synapse_client=synapse_client)

    @otel_trace_method(
        method_to_trace_name=lambda self, **kwargs: f"Team_Members: {self.name}"
    )
    async def members_async(
        self, *, synapse_client: Optional[Synapse] = None
    ) -> List[TeamMember]:
        """
        Gets the TeamMembers associated with a team given the ID field on the
        Team instance.

        Arguments:
            synapse_client: If not passed in and caching was not disabled by
                `Synapse.allow_client_caching(False)` this will use the last created
                instance from the Synapse class constructor.

        Returns:
            List[TeamMember]: A List of TeamMember objects.

        Example: List the members of a team
            &nbsp;
            List the current members of a team.
            ```python
            import asyncio
            from synapseclient import Synapse
            from synapseclient.models import Team

            syn = Synapse()
            syn.login()

            async def list_team_members():
                team = await Team.from_id_async(id=123456)
                members = await team.members_async()
                for member in members:
                    print(f"{member.member.user_name} (admin: {member.is_admin})")
                return members

            team_members = asyncio.run(list_team_members())
            ```
        """
        team_members = await get_team_members(
            team=self.id, synapse_client=synapse_client
        )
        team_member_list = [
            TeamMember().fill_from_dict(synapse_team_member=member)
            for member in team_members
        ]
        return team_member_list

    @otel_trace_method(
        method_to_trace_name=lambda self, **kwargs: f"Team_Invite: {self.name}"
    )
    async def invite_async(
        self,
        user: Union[str, int],
        message: str,
        force: bool = True,
        return_entities: bool = False,
        *,
        synapse_client: Optional[Synapse] = None,
    ) -> dict[str, Any] | MembershipInvitation | None:
        """Invites a user to a team given the ID field on the Team instance.

        Arguments:
            user: The username or ID of the user to invite.
            message: The message to send.
            force: If True, cancels the user's open invitations to this team and
                sends a new one. If False, sends nothing when the user already has
                an open invitation. Existing members are never invited, whatever
                this is set to. Invitations sent by email can't be matched to a
                user ID, because Synapse doesn't return other users' email
                addresses. So an earlier email invitation to the same person is
                not detected: with `force=False` a second invitation is sent, and
                with `force=True` the email invitation is not cancelled.
                Defaults to True.
            return_entities: If True, return the sent invitation as a
                `MembershipInvitation` object instead of a dictionary. Defaults to
                False for backwards compatibility. The object-returning shape will
                become the default in v5.0.0, at which point this parameter will be
                removed.
            synapse_client: If not passed in and caching was not disabled by
                `Synapse.allow_client_caching(False)` this will use the last created
                instance from the Synapse class constructor.

        Returns:
            If `return_entities` is False (default): the invitation that was sent as
            a dictionary, or None if an invite was not sent.

            If `return_entities` is True: the `MembershipInvitation` that was sent, or
            None if an invite was not sent.

        Example: Invite a user to a team
            &nbsp;
            Send an invitation for a user to join a team.
            ```python
            import asyncio
            from synapseclient import Synapse
            from synapseclient.models import Team

            syn = Synapse()
            syn.login()

            async def invite_user():
                team = await Team.from_id_async(id=123456)
                invitation = await team.invite_async(
                    user="my_username",
                    message="Please join my team!",
                    return_entities=True,
                )
                if invitation:
                    print(f"Sent invitation {invitation.id}")
                return invitation

            asyncio.run(invite_user())
            ```
        """
        invite = await invite_to_team(
            team=self.id,
            user=user,
            message=message,
            force=force,
            synapse_client=synapse_client,
        )
        if not invite:
            return None

        invitation = MembershipInvitation().fill_from_dict(invite)

        from synapseclient import Synapse

        client = Synapse.get_client(synapse_client=synapse_client)
        client.logger.info(
            f"Invited user {invitation.invitee_id} to team {invitation.team_id}"
        )

        if return_entities:
            return invitation

        client.logger.warning(
            "Team.invite will return a MembershipInvitation object instead of a "
            "dictionary starting in v5.0.0. Pass return_entities=True to opt in to "
            "the new return type early and silence this warning."
        )
        return invite

    @otel_trace_method(
        method_to_trace_name=lambda self, **kwargs: f"Team_Open_Invitations: {self.name}"
    )
    async def open_invitations_async(
        self, *, synapse_client: Optional[Synapse] = None
    ) -> List[Dict[str, str]]:
        """Gets all open invitations for a team given the ID field on the Team instance.

        Arguments:
            synapse_client: If not passed in and caching was not disabled by
                `Synapse.allow_client_caching(False)` this will use the last created
                instance from the Synapse class constructor.

        Returns:
            List[dict]: A list of invitations.

        Example: List the open invitations for a team
            &nbsp;
            List all pending invitations for a team.
            ```python
            import asyncio
            from synapseclient import Synapse
            from synapseclient.models import Team

            syn = Synapse()
            syn.login()

            async def list_open_invitations():
                team = await Team.from_id_async(id=123456)
                invitations = await team.open_invitations_async()
                return invitations

            open_invitations = asyncio.run(list_open_invitations())
            ```
        """
        invitations = await get_team_open_invitations(
            team=self.id, synapse_client=synapse_client
        )
        return list(invitations)

    @staticmethod
    async def delete_invitation_async(
        invitation_id: str, *, synapse_client: Optional[Synapse] = None
    ) -> None:
        """Deletes an open invitation to a team. Note: The client must be an
        administrator of the Team referenced by the invitation, or the invitee,
        to make this request.

        Arguments:
            invitation_id: The ID of the invitation to delete. This can be found
                on the invitations returned by
                [open_invitations][synapseclient.models.Team.open_invitations].
            synapse_client: If not passed in and caching was not disabled by
                `Synapse.allow_client_caching(False)` this will use the last created
                instance from the Synapse class constructor.

        Returns:
            None

        Example: Delete an open invitation to a team
            &nbsp;
            Cancel a pending invitation to a team.
            ```python
            import asyncio
            from synapseclient import Synapse
            from synapseclient.models import Team

            syn = Synapse()
            syn.login()

            async def delete_open_invitation():
                team = await Team.from_id_async(id=123456)
                open_invitations = await team.open_invitations_async()
                if not open_invitations:
                    print("No open invitations to delete.")
                    return

                # Delete the first open invitation
                await Team.delete_invitation_async(
                    invitation_id=open_invitations[0]["id"]
                )

            asyncio.run(delete_open_invitation())
            ```
        """
        await delete_membership_invitation(
            invitation_id=invitation_id, synapse_client=synapse_client
        )

    async def get_user_membership_status_async(
        self,
        user_id: str,
        *,
        synapse_client: Optional[Synapse] = None,
    ) -> TeamMembershipStatus:
        """Retrieve a user's Team Membership Status bundle for this team.

        Arguments:
            user_id: Synapse user ID
            synapse_client: If not passed in and caching was not disabled by
                `Synapse.allow_client_caching(False)` this will use the last created
                instance from the Synapse class constructor.

        Returns:
            TeamMembershipStatus object

        Example: Check if a user is a member of a team
            &nbsp;
            This example shows how to check a user's membership status in a team.
            ```python
            import asyncio
            from synapseclient import Synapse
            from synapseclient.models import Team

            syn = Synapse()
            syn.login()

            async def check_membership():
                # Get a team by ID
                team = await Team.from_id_async(id=123456)

                # Check membership status for a specific user
                user_id = "3350396"  # Replace with actual user ID
                status = await team.get_user_membership_status_async(user_id)

                print(f"User ID: {status.user_id}")
                print(f"Is member: {status.is_member}")
                print(f"Can join: {status.can_join}")
                print(f"Has open invitation: {status.has_open_invitation}")
                print(f"Has open request: {status.has_open_request}")
                print(f"Membership approval required: {status.membership_approval_required}")

            asyncio.run(check_membership())
            ```
        """
        from synapseclient import Synapse

        client = Synapse.get_client(synapse_client=synapse_client)
        status = await get_membership_status(
            user_id=user_id, team=self.id, synapse_client=client
        )
        return TeamMembershipStatus().fill_from_dict(status)
